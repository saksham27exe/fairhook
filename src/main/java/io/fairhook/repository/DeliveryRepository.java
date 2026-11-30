package io.fairhook.repository;

import io.fairhook.domain.ClaimedDelivery;
import io.fairhook.domain.DeliveryRecord;
import io.fairhook.domain.DeliveryStatus;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Repository
public class DeliveryRepository {

    private static final RowMapper<DeliveryRecord> ROW_MAPPER = DeliveryRepository::mapRow;
    private static final RowMapper<ClaimedDelivery> CLAIMED_ROW_MAPPER = DeliveryRepository::mapClaimedRow;

    private final NamedParameterJdbcTemplate jdbc;

    public DeliveryRepository(NamedParameterJdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public record InsertOutcome(DeliveryRecord delivery, boolean created) {
    }

    public InsertOutcome insertIdempotent(
            UUID id,
            UUID endpointId,
            String idempotencyKey,
            String eventType,
            byte[] payload,
            String contentType
    ) {
        String insertSql = """
                INSERT INTO deliveries (
                    id, endpoint_id, idempotency_key, event_type, payload, content_type, status
                )
                VALUES (:id, :endpointId, :idempotencyKey, :eventType, :payload, :contentType, 'PENDING')
                ON CONFLICT (endpoint_id, idempotency_key) DO NOTHING
                RETURNING id, endpoint_id, idempotency_key, event_type, payload, content_type,
                          status, attempt_count, next_attempt_at, lease_until, fence_token,
                          claimed_by, last_http_status, last_error_code, created_at, updated_at, completed_at
                """;
        var params = new MapSqlParameterSource()
                .addValue("id", id)
                .addValue("endpointId", endpointId)
                .addValue("idempotencyKey", idempotencyKey)
                .addValue("eventType", eventType)
                .addValue("payload", payload)
                .addValue("contentType", contentType);

        List<DeliveryRecord> inserted = jdbc.query(insertSql, params, ROW_MAPPER);
        if (!inserted.isEmpty()) {
            return new InsertOutcome(inserted.getFirst(), true);
        }

        DeliveryRecord existing = findByEndpointAndIdempotencyKey(endpointId, idempotencyKey)
                .orElseThrow(() -> new IllegalStateException(
                        "Delivery row missing after ON CONFLICT DO NOTHING for endpoint="
                                + endpointId + ", key=" + idempotencyKey));
        return new InsertOutcome(existing, false);
    }

    /**
     * Claims a fair batch across active, circuit-CLOSED endpoints using two-level round-robin:
     * tenants take turns first, and within a tenant its endpoints take turns. A tenant with ten
     * endpoints therefore gets the same share of a contended batch as a tenant with one. Each
     * endpoint's global {@code max_in_flight} limit is respected and row leases are acquired via
     * {@code FOR UPDATE SKIP LOCKED}.
     */
    public List<ClaimedDelivery> claimClosedBatch(
            String workerId,
            int batchSize,
            int perEndpointCap,
            Duration leaseDuration
    ) {
        if (batchSize <= 0) {
            return List.of();
        }
        String sql = """
                WITH endpoint_inflight AS (
                    SELECT endpoint_id, COUNT(*)::int AS inflight_count
                    FROM deliveries
                    WHERE status = 'IN_FLIGHT'
                    GROUP BY endpoint_id
                ),
                eligible_endpoints AS (
                    SELECT e.id,
                           e.tenant_id,
                           LEAST(:perEndpointCap, GREATEST(0, e.max_in_flight - COALESCE(ei.inflight_count, 0))) AS endpoint_quota
                    FROM endpoints e
                    LEFT JOIN endpoint_inflight ei ON ei.endpoint_id = e.id
                    WHERE e.status = 'ACTIVE'
                      AND e.circuit_state = 'CLOSED'
                      AND COALESCE(ei.inflight_count, 0) < e.max_in_flight
                ),
                per_endpoint_candidates AS (
                    SELECT d.id,
                           d.endpoint_id,
                           ee.tenant_id,
                           d.next_attempt_at,
                           ROW_NUMBER() OVER (
                               PARTITION BY d.endpoint_id
                               ORDER BY d.next_attempt_at ASC, d.created_at ASC, d.id ASC
                           ) AS rn
                    FROM eligible_endpoints ee
                    CROSS JOIN LATERAL (
                        SELECT d2.id, d2.endpoint_id, d2.next_attempt_at, d2.created_at
                        FROM deliveries d2
                        WHERE d2.endpoint_id = ee.id
                          AND d2.status = 'PENDING'
                          AND d2.next_attempt_at <= NOW()
                        ORDER BY d2.next_attempt_at ASC, d2.created_at ASC, d2.id ASC
                        LIMIT ee.endpoint_quota
                    ) d
                ),
                per_tenant_candidates AS (
                    -- Round-robin over the tenant's endpoints: every endpoint's 1st row, then every 2nd...
                    SELECT id,
                           next_attempt_at,
                           ROW_NUMBER() OVER (
                               PARTITION BY tenant_id
                               ORDER BY rn ASC, next_attempt_at ASC, endpoint_id ASC
                           ) AS tenant_rn
                    FROM per_endpoint_candidates
                ),
                selected AS (
                    -- Round-robin over tenants: every tenant's 1st row before any tenant's 2nd.
                    SELECT id
                    FROM per_tenant_candidates
                    ORDER BY tenant_rn ASC, next_attempt_at ASC
                    LIMIT :batchSize
                ),
                locked AS (
                    SELECT d.id
                    FROM deliveries d
                    JOIN selected s ON s.id = d.id
                    WHERE d.status = 'PENDING'
                    FOR UPDATE OF d SKIP LOCKED
                ),
                updated AS (
                    UPDATE deliveries d
                    SET status = 'IN_FLIGHT',
                        lease_until = NOW() + make_interval(secs => :leaseSeconds),
                        fence_token = d.fence_token + 1,
                        claimed_by = :workerId,
                        updated_at = NOW()
                    FROM locked
                    WHERE d.id = locked.id
                    RETURNING d.id, d.endpoint_id, d.idempotency_key, d.event_type, d.payload, d.content_type,
                              d.attempt_count, d.fence_token, d.lease_until
                )
                SELECT u.id AS delivery_id,
                       u.endpoint_id,
                       e.tenant_id,
                       e.url AS target_url,
                       e.signing_secret,
                       e.max_in_flight,
                       e.max_attempts,
                       u.idempotency_key,
                       u.event_type,
                       u.payload,
                       u.content_type,
                       u.attempt_count,
                       u.fence_token,
                       u.lease_until,
                       FALSE AS half_open_probe
                FROM updated u
                JOIN endpoints e ON e.id = u.endpoint_id
                """;
        var params = new MapSqlParameterSource()
                .addValue("workerId", workerId)
                .addValue("batchSize", batchSize)
                .addValue("perEndpointCap", perEndpointCap)
                .addValue("leaseSeconds", leaseDuration.toMillis() / 1000.0d);
        return jdbc.query(sql, params, CLAIMED_ROW_MAPPER);
    }

    /**
     * Atomically promotes at most {@code maxProbes} cooled-down {@code OPEN} endpoints (or expired
     * {@code HALF_OPEN} probes) to {@code HALF_OPEN} and claims exactly one probe delivery per endpoint.
     */
    public List<ClaimedDelivery> claimHalfOpenProbes(
            String workerId,
            int maxProbes,
            Duration deliveryLeaseDuration,
            Duration halfOpenProbeLease
    ) {
        if (maxProbes <= 0) {
            return List.of();
        }
        String sql = """
                WITH candidate_endpoints AS (
                    SELECT e.id
                    FROM endpoints e
                    WHERE e.status = 'ACTIVE'
                      AND (
                          (e.circuit_state = 'OPEN' AND e.cooldown_until <= NOW())
                          OR (e.circuit_state = 'HALF_OPEN'
                              AND (e.half_open_probe_until IS NULL OR e.half_open_probe_until <= NOW()))
                      )
                      AND EXISTS (
                          SELECT 1
                          FROM deliveries d
                          WHERE d.endpoint_id = e.id
                            AND d.status = 'PENDING'
                            AND d.next_attempt_at <= NOW()
                      )
                    ORDER BY COALESCE(e.cooldown_until, e.half_open_probe_until) ASC NULLS FIRST
                    LIMIT :maxProbes
                    FOR UPDATE OF e SKIP LOCKED
                ),
                picked_delivery AS (
                    SELECT DISTINCT ON (d.endpoint_id)
                           d.id AS delivery_id,
                           d.endpoint_id
                    FROM deliveries d
                    JOIN candidate_endpoints ce ON ce.id = d.endpoint_id
                    WHERE d.status = 'PENDING'
                      AND d.next_attempt_at <= NOW()
                    ORDER BY d.endpoint_id, d.next_attempt_at ASC, d.created_at ASC, d.id ASC
                ),
                locked_delivery AS (
                    SELECT d.id, d.endpoint_id
                    FROM deliveries d
                    JOIN picked_delivery pd ON pd.delivery_id = d.id
                    WHERE d.status = 'PENDING'
                    FOR UPDATE OF d SKIP LOCKED
                ),
                promoted_endpoints AS (
                    UPDATE endpoints e
                    SET circuit_state = 'HALF_OPEN',
                        half_open_probe_until = NOW() + make_interval(secs => :probeLeaseSeconds),
                        updated_at = NOW()
                    FROM locked_delivery ld
                    WHERE e.id = ld.endpoint_id
                    RETURNING e.id, e.tenant_id, e.url, e.signing_secret, e.max_in_flight, e.max_attempts
                ),
                updated_deliveries AS (
                    UPDATE deliveries d
                    SET status = 'IN_FLIGHT',
                        lease_until = NOW() + make_interval(secs => :deliveryLeaseSeconds),
                        fence_token = d.fence_token + 1,
                        claimed_by = :workerId,
                        updated_at = NOW()
                    FROM locked_delivery ld
                    WHERE d.id = ld.id
                    RETURNING d.id, d.endpoint_id, d.idempotency_key, d.event_type, d.payload, d.content_type,
                              d.attempt_count, d.fence_token, d.lease_until
                )
                SELECT ud.id AS delivery_id,
                       ud.endpoint_id,
                       pe.tenant_id,
                       pe.url AS target_url,
                       pe.signing_secret,
                       pe.max_in_flight,
                       pe.max_attempts,
                       ud.idempotency_key,
                       ud.event_type,
                       ud.payload,
                       ud.content_type,
                       ud.attempt_count,
                       ud.fence_token,
                       ud.lease_until,
                       TRUE AS half_open_probe
                FROM updated_deliveries ud
                JOIN promoted_endpoints pe ON pe.id = ud.endpoint_id
                """;
        var params = new MapSqlParameterSource()
                .addValue("workerId", workerId)
                .addValue("maxProbes", maxProbes)
                .addValue("deliveryLeaseSeconds", deliveryLeaseDuration.toMillis() / 1000.0d)
                .addValue("probeLeaseSeconds", halfOpenProbeLease.toMillis() / 1000.0d);
        return jdbc.query(sql, params, CLAIMED_ROW_MAPPER);
    }

    public int commitDelivered(UUID deliveryId, long fenceToken, int httpStatus) {
        String sql = """
                UPDATE deliveries
                SET status = 'DELIVERED',
                    attempt_count = attempt_count + 1,
                    lease_until = NULL,
                    claimed_by = NULL,
                    last_http_status = :httpStatus,
                    last_error_code = NULL,
                    completed_at = NOW(),
                    updated_at = NOW()
                WHERE id = :deliveryId
                  AND fence_token = :fenceToken
                  AND status = 'IN_FLIGHT'
                """;
        return jdbc.update(sql, new MapSqlParameterSource()
                .addValue("deliveryId", deliveryId)
                .addValue("fenceToken", fenceToken)
                .addValue("httpStatus", httpStatus));
    }

    /**
     * Hands a claimed delivery back to the queue without counting an attempt (nothing was sent).
     * Fenced like every other commit, so a stale holder cannot release someone else's lease.
     */
    public int releaseClaim(UUID deliveryId, long fenceToken, Duration delay) {
        String sql = """
                UPDATE deliveries
                SET status = 'PENDING',
                    next_attempt_at = NOW() + make_interval(secs => :delaySeconds),
                    lease_until = NULL,
                    claimed_by = NULL,
                    updated_at = NOW()
                WHERE id = :deliveryId
                  AND fence_token = :fenceToken
                  AND status = 'IN_FLIGHT'
                """;
        return jdbc.update(sql, new MapSqlParameterSource()
                .addValue("deliveryId", deliveryId)
                .addValue("fenceToken", fenceToken)
                .addValue("delaySeconds", Math.max(0L, delay.toMillis()) / 1000.0d));
    }

    public int commitRetry(
            UUID deliveryId,
            long fenceToken,
            Duration delay,
            Integer httpStatus,
            String errorCode
    ) {
        String sql = """
                UPDATE deliveries
                SET status = 'PENDING',
                    attempt_count = attempt_count + 1,
                    next_attempt_at = NOW() + make_interval(secs => :delaySeconds),
                    lease_until = NULL,
                    claimed_by = NULL,
                    last_http_status = :httpStatus,
                    last_error_code = :errorCode,
                    updated_at = NOW()
                WHERE id = :deliveryId
                  AND fence_token = :fenceToken
                  AND status = 'IN_FLIGHT'
                """;
        return jdbc.update(sql, new MapSqlParameterSource()
                .addValue("deliveryId", deliveryId)
                .addValue("fenceToken", fenceToken)
                .addValue("delaySeconds", Math.max(0L, delay.toMillis()) / 1000.0d)
                .addValue("httpStatus", httpStatus)
                .addValue("errorCode", errorCode));
    }

    public int commitTerminalFailure(
            UUID deliveryId,
            long fenceToken,
            DeliveryStatus terminalStatus,
            Integer httpStatus,
            String errorCode
    ) {
        if (terminalStatus != DeliveryStatus.FAILED && terminalStatus != DeliveryStatus.DLQ) {
            throw new IllegalArgumentException("Expected terminal failure status FAILED or DLQ, got " + terminalStatus);
        }
        String sql = """
                UPDATE deliveries
                SET status = :status,
                    attempt_count = attempt_count + 1,
                    lease_until = NULL,
                    claimed_by = NULL,
                    last_http_status = :httpStatus,
                    last_error_code = :errorCode,
                    completed_at = NOW(),
                    updated_at = NOW()
                WHERE id = :deliveryId
                  AND fence_token = :fenceToken
                  AND status = 'IN_FLIGHT'
                """;
        return jdbc.update(sql, new MapSqlParameterSource()
                .addValue("deliveryId", deliveryId)
                .addValue("fenceToken", fenceToken)
                .addValue("status", terminalStatus.name())
                .addValue("httpStatus", httpStatus)
                .addValue("errorCode", errorCode));
    }

    /**
     * Reclaims expired {@code IN_FLIGHT} leases atomically, incrementing {@code fence_token} so
     * paused workers cannot overwrite subsequent attempts, and logging {@code LEASE_EXPIRED}.
     */
    public int reclaimExpiredLeases(String reaperWorkerId, int batchSize) {
        String sql = """
                WITH expired AS (
                    SELECT d.id, d.endpoint_id, d.attempt_count, d.fence_token, e.max_attempts
                    FROM deliveries d
                    JOIN endpoints e ON e.id = d.endpoint_id
                    WHERE d.status = 'IN_FLIGHT'
                      AND d.lease_until < NOW()
                    ORDER BY d.lease_until ASC
                    LIMIT :batchSize
                    FOR UPDATE OF d SKIP LOCKED
                ),
                reclaimed AS (
                    UPDATE deliveries d
                    SET status = CASE WHEN ex.attempt_count + 1 >= ex.max_attempts THEN 'DLQ' ELSE 'PENDING' END,
                        attempt_count = ex.attempt_count + 1,
                        fence_token = d.fence_token + 1,
                        lease_until = NULL,
                        claimed_by = NULL,
                        next_attempt_at = CASE WHEN ex.attempt_count + 1 >= ex.max_attempts THEN d.next_attempt_at ELSE NOW() END,
                        last_error_code = 'LEASE_EXPIRED',
                        completed_at = CASE WHEN ex.attempt_count + 1 >= ex.max_attempts THEN NOW() ELSE NULL END,
                        updated_at = NOW()
                    FROM expired ex
                    WHERE d.id = ex.id
                    RETURNING d.id, d.endpoint_id, d.attempt_count, ex.fence_token AS expired_fence_token
                )
                INSERT INTO delivery_attempts (
                    delivery_id, endpoint_id, attempt_number, fence_token, worker_id,
                    outcome, duration_ms, error_message
                )
                SELECT r.id, r.endpoint_id, r.attempt_count, r.expired_fence_token, :reaperWorkerId,
                       'LEASE_EXPIRED', 0, 'Worker lease expired before commit'
                FROM reclaimed r
                RETURNING delivery_id
                """;
        List<UUID> reclaimedIds = jdbc.queryForList(
                sql,
                new MapSqlParameterSource()
                        .addValue("batchSize", batchSize)
                        .addValue("reaperWorkerId", reaperWorkerId),
                UUID.class
        );
        return reclaimedIds.size();
    }

    public Optional<DeliveryRecord> findById(UUID id) {
        String sql = """
                SELECT id, endpoint_id, idempotency_key, event_type, payload, content_type,
                       status, attempt_count, next_attempt_at, lease_until, fence_token,
                       claimed_by, last_http_status, last_error_code, created_at, updated_at, completed_at
                FROM deliveries
                WHERE id = :id
                """;
        return jdbc.query(sql, new MapSqlParameterSource("id", id), ROW_MAPPER).stream().findFirst();
    }

    public Optional<DeliveryRecord> findByEndpointAndIdempotencyKey(UUID endpointId, String idempotencyKey) {
        String sql = """
                SELECT id, endpoint_id, idempotency_key, event_type, payload, content_type,
                       status, attempt_count, next_attempt_at, lease_until, fence_token,
                       claimed_by, last_http_status, last_error_code, created_at, updated_at, completed_at
                FROM deliveries
                WHERE endpoint_id = :endpointId AND idempotency_key = :idempotencyKey
                """;
        return jdbc.query(sql, new MapSqlParameterSource()
                .addValue("endpointId", endpointId)
                .addValue("idempotencyKey", idempotencyKey), ROW_MAPPER).stream().findFirst();
    }

    public List<DeliveryRecord> findByFilter(UUID endpointId, DeliveryStatus status, int limit) {
        var params = new MapSqlParameterSource("limit", limit);
        var sql = new StringBuilder("""
                SELECT id, endpoint_id, idempotency_key, event_type, payload, content_type,
                       status, attempt_count, next_attempt_at, lease_until, fence_token,
                       claimed_by, last_http_status, last_error_code, created_at, updated_at, completed_at
                FROM deliveries
                WHERE 1=1
                """);
        if (endpointId != null) {
            sql.append(" AND endpoint_id = :endpointId");
            params.addValue("endpointId", endpointId);
        }
        if (status != null) {
            sql.append(" AND status = :status");
            params.addValue("status", status.name());
        }
        sql.append(" ORDER BY created_at DESC LIMIT :limit");
        return jdbc.query(sql.toString(), params, ROW_MAPPER);
    }

    private static DeliveryRecord mapRow(ResultSet rs, int rowNum) throws SQLException {
        return new DeliveryRecord(
                rs.getObject("id", UUID.class),
                rs.getObject("endpoint_id", UUID.class),
                rs.getString("idempotency_key"),
                rs.getString("event_type"),
                rs.getBytes("payload"),
                rs.getString("content_type"),
                DeliveryStatus.valueOf(rs.getString("status")),
                rs.getInt("attempt_count"),
                toInstant(rs.getObject("next_attempt_at", OffsetDateTime.class)),
                toInstant(rs.getObject("lease_until", OffsetDateTime.class)),
                rs.getLong("fence_token"),
                rs.getString("claimed_by"),
                rs.getObject("last_http_status", Integer.class),
                rs.getString("last_error_code"),
                toInstant(rs.getObject("created_at", OffsetDateTime.class)),
                toInstant(rs.getObject("updated_at", OffsetDateTime.class)),
                toInstant(rs.getObject("completed_at", OffsetDateTime.class))
        );
    }

    protected static ClaimedDelivery mapClaimedRow(ResultSet rs, int rowNum) throws SQLException {
        return new ClaimedDelivery(
                rs.getObject("delivery_id", UUID.class),
                rs.getObject("endpoint_id", UUID.class),
                rs.getString("tenant_id"),
                rs.getString("target_url"),
                rs.getString("signing_secret"),
                rs.getInt("max_in_flight"),
                rs.getInt("max_attempts"),
                rs.getString("idempotency_key"),
                rs.getString("event_type"),
                rs.getBytes("payload"),
                rs.getString("content_type"),
                rs.getInt("attempt_count"),
                rs.getLong("fence_token"),
                toInstant(rs.getObject("lease_until", OffsetDateTime.class)),
                rs.getBoolean("half_open_probe")
        );
    }

    private static Instant toInstant(OffsetDateTime odt) {
        return odt != null ? odt.toInstant() : null;
    }
}
