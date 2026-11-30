package io.fairhook.repository;

import io.fairhook.domain.AttemptOutcome;
import io.fairhook.domain.DeliveryAttemptRecord;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;

@Repository
public class DeliveryAttemptRepository {

    private static final RowMapper<DeliveryAttemptRecord> ROW_MAPPER = DeliveryAttemptRepository::mapRow;

    private final NamedParameterJdbcTemplate jdbc;

    public DeliveryAttemptRepository(NamedParameterJdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public void append(
            UUID deliveryId,
            UUID endpointId,
            int attemptNumber,
            long fenceToken,
            String workerId,
            AttemptOutcome outcome,
            Integer httpStatus,
            long durationMs,
            String errorMessage,
            String responseSnippet
    ) {
        String sql = """
                INSERT INTO delivery_attempts (
                    delivery_id, endpoint_id, attempt_number, fence_token, worker_id,
                    outcome, http_status, duration_ms, error_message, response_snippet
                )
                VALUES (
                    :deliveryId, :endpointId, :attemptNumber, :fenceToken, :workerId,
                    :outcome, :httpStatus, :durationMs, :errorMessage, :responseSnippet
                )
                """;
        var params = new MapSqlParameterSource()
                .addValue("deliveryId", deliveryId)
                .addValue("endpointId", endpointId)
                .addValue("attemptNumber", attemptNumber)
                .addValue("fenceToken", fenceToken)
                .addValue("workerId", workerId)
                .addValue("outcome", outcome.name())
                .addValue("httpStatus", httpStatus)
                .addValue("durationMs", Math.max(0L, durationMs))
                .addValue("errorMessage", truncate(errorMessage, 512))
                .addValue("responseSnippet", truncate(responseSnippet, 1024));
        jdbc.update(sql, params);
    }

    public List<DeliveryAttemptRecord> findByDeliveryId(UUID deliveryId) {
        String sql = """
                SELECT id, delivery_id, endpoint_id, attempt_number, fence_token, worker_id,
                       outcome, http_status, duration_ms, error_message, response_snippet, attempted_at
                FROM delivery_attempts
                WHERE delivery_id = :deliveryId
                ORDER BY id ASC
                """;
        return jdbc.query(sql, new MapSqlParameterSource("deliveryId", deliveryId), ROW_MAPPER);
    }

    private static DeliveryAttemptRecord mapRow(ResultSet rs, int rowNum) throws SQLException {
        OffsetDateTime odt = rs.getObject("attempted_at", OffsetDateTime.class);
        return new DeliveryAttemptRecord(
                rs.getLong("id"),
                rs.getObject("delivery_id", UUID.class),
                rs.getObject("endpoint_id", UUID.class),
                rs.getInt("attempt_number"),
                rs.getLong("fence_token"),
                rs.getString("worker_id"),
                AttemptOutcome.valueOf(rs.getString("outcome")),
                rs.getObject("http_status", Integer.class),
                rs.getLong("duration_ms"),
                rs.getString("error_message"),
                rs.getString("response_snippet"),
                odt != null ? odt.toInstant() : null
        );
    }

    private static String truncate(String s, int maxLen) {
        if (s == null || s.length() <= maxLen) {
            return s;
        }
        return s.substring(0, maxLen);
    }
}
