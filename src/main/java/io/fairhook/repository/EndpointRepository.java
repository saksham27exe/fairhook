package io.fairhook.repository;

import io.fairhook.domain.CircuitState;
import io.fairhook.domain.EndpointRecord;
import io.fairhook.domain.EndpointStatus;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Repository
public class EndpointRepository {

    private static final RowMapper<EndpointRecord> ROW_MAPPER = EndpointRepository::mapRow;

    private final NamedParameterJdbcTemplate jdbc;

    public EndpointRepository(NamedParameterJdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public EndpointRecord insert(
            UUID id,
            String tenantId,
            String url,
            String signingSecret,
            int maxInFlight,
            int maxAttempts
    ) {
        String sql = """
                INSERT INTO endpoints (id, tenant_id, url, signing_secret, max_in_flight, max_attempts)
                VALUES (:id, :tenantId, :url, :signingSecret, :maxInFlight, :maxAttempts)
                RETURNING id, tenant_id, url, signing_secret, status, max_in_flight, max_attempts,
                          circuit_state, consecutive_failures, cooldown_until, half_open_probe_until,
                          created_at, updated_at
                """;
        var params = new MapSqlParameterSource()
                .addValue("id", id)
                .addValue("tenantId", tenantId)
                .addValue("url", url)
                .addValue("signingSecret", signingSecret)
                .addValue("maxInFlight", maxInFlight)
                .addValue("maxAttempts", maxAttempts);
        return jdbc.queryForObject(sql, params, ROW_MAPPER);
    }

    public Optional<EndpointRecord> findById(UUID id) {
        String sql = """
                SELECT id, tenant_id, url, signing_secret, status, max_in_flight, max_attempts,
                       circuit_state, consecutive_failures, cooldown_until, half_open_probe_until,
                       created_at, updated_at
                FROM endpoints
                WHERE id = :id
                """;
        List<EndpointRecord> rows = jdbc.query(sql, new MapSqlParameterSource("id", id), ROW_MAPPER);
        return rows.stream().findFirst();
    }

    public List<EndpointRecord> findAll(String tenantId, int limit) {
        if (tenantId != null && !tenantId.isBlank()) {
            String sql = """
                    SELECT id, tenant_id, url, signing_secret, status, max_in_flight, max_attempts,
                           circuit_state, consecutive_failures, cooldown_until, half_open_probe_until,
                           created_at, updated_at
                    FROM endpoints
                    WHERE tenant_id = :tenantId
                    ORDER BY created_at DESC
                    LIMIT :limit
                    """;
            return jdbc.query(sql, new MapSqlParameterSource()
                    .addValue("tenantId", tenantId)
                    .addValue("limit", limit), ROW_MAPPER);
        }
        String sql = """
                SELECT id, tenant_id, url, signing_secret, status, max_in_flight, max_attempts,
                       circuit_state, consecutive_failures, cooldown_until, half_open_probe_until,
                       created_at, updated_at
                FROM endpoints
                ORDER BY created_at DESC
                LIMIT :limit
                """;
        return jdbc.query(sql, new MapSqlParameterSource("limit", limit), ROW_MAPPER);
    }

    public Optional<EndpointRecord> updateConfig(
            UUID id,
            EndpointStatus status,
            Integer maxInFlight,
            Integer maxAttempts,
            boolean resetCircuit
    ) {
        String sql = """
                UPDATE endpoints
                SET status = COALESCE(:status, status),
                    max_in_flight = COALESCE(:maxInFlight, max_in_flight),
                    max_attempts = COALESCE(:maxAttempts, max_attempts),
                    circuit_state = CASE WHEN :resetCircuit THEN 'CLOSED' ELSE circuit_state END,
                    consecutive_failures = CASE WHEN :resetCircuit THEN 0 ELSE consecutive_failures END,
                    cooldown_until = CASE WHEN :resetCircuit THEN NULL ELSE cooldown_until END,
                    half_open_probe_until = CASE WHEN :resetCircuit THEN NULL ELSE half_open_probe_until END,
                    updated_at = NOW()
                WHERE id = :id
                RETURNING id, tenant_id, url, signing_secret, status, max_in_flight, max_attempts,
                          circuit_state, consecutive_failures, cooldown_until, half_open_probe_until,
                          created_at, updated_at
                """;
        var params = new MapSqlParameterSource()
                .addValue("id", id)
                .addValue("status", status != null ? status.name() : null)
                .addValue("maxInFlight", maxInFlight)
                .addValue("maxAttempts", maxAttempts)
                .addValue("resetCircuit", resetCircuit);
        List<EndpointRecord> rows = jdbc.query(sql, params, ROW_MAPPER);
        return rows.stream().findFirst();
    }

    private static EndpointRecord mapRow(ResultSet rs, int rowNum) throws SQLException {
        return new EndpointRecord(
                rs.getObject("id", UUID.class),
                rs.getString("tenant_id"),
                rs.getString("url"),
                rs.getString("signing_secret"),
                EndpointStatus.valueOf(rs.getString("status")),
                rs.getInt("max_in_flight"),
                rs.getInt("max_attempts"),
                CircuitState.valueOf(rs.getString("circuit_state")),
                rs.getInt("consecutive_failures"),
                toInstant(rs.getObject("cooldown_until", OffsetDateTime.class)),
                toInstant(rs.getObject("half_open_probe_until", OffsetDateTime.class)),
                toInstant(rs.getObject("created_at", OffsetDateTime.class)),
                toInstant(rs.getObject("updated_at", OffsetDateTime.class))
        );
    }

    private static Instant toInstant(OffsetDateTime odt) {
        return odt != null ? odt.toInstant() : null;
    }
}
