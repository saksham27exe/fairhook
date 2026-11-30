CREATE TABLE endpoints (
    id                    UUID PRIMARY KEY,
    tenant_id             VARCHAR(128) NOT NULL,
    url                   TEXT NOT NULL,
    signing_secret        VARCHAR(255) NOT NULL,
    status                VARCHAR(32) NOT NULL DEFAULT 'ACTIVE'
                              CHECK (status IN ('ACTIVE', 'DISABLED')),
    max_in_flight         INT NOT NULL DEFAULT 10
                              CHECK (max_in_flight > 0 AND max_in_flight <= 500),
    max_attempts          INT NOT NULL DEFAULT 8
                              CHECK (max_attempts > 0 AND max_attempts <= 50),
    circuit_state         VARCHAR(16) NOT NULL DEFAULT 'CLOSED'
                              CHECK (circuit_state IN ('CLOSED', 'OPEN', 'HALF_OPEN')),
    consecutive_failures  INT NOT NULL DEFAULT 0
                              CHECK (consecutive_failures >= 0),
    cooldown_until        TIMESTAMPTZ NULL,
    half_open_probe_until TIMESTAMPTZ NULL,
    created_at            TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at            TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_endpoints_tenant_id
    ON endpoints (tenant_id);

CREATE INDEX idx_endpoints_open_cooldown
    ON endpoints (cooldown_until)
    WHERE status = 'ACTIVE' AND circuit_state = 'OPEN';

CREATE INDEX idx_endpoints_half_open_probe
    ON endpoints (half_open_probe_until)
    WHERE status = 'ACTIVE' AND circuit_state = 'HALF_OPEN';

CREATE TABLE deliveries (
    id               UUID PRIMARY KEY,
    endpoint_id      UUID NOT NULL REFERENCES endpoints(id),
    idempotency_key  VARCHAR(255) NOT NULL,
    event_type       VARCHAR(128) NOT NULL,
    payload          BYTEA NOT NULL,
    content_type     VARCHAR(128) NOT NULL DEFAULT 'application/json',
    status           VARCHAR(16) NOT NULL
                         CHECK (status IN ('PENDING', 'IN_FLIGHT', 'DELIVERED', 'FAILED', 'DLQ')),
    attempt_count    INT NOT NULL DEFAULT 0
                         CHECK (attempt_count >= 0),
    next_attempt_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    lease_until      TIMESTAMPTZ NULL,
    fence_token      BIGINT NOT NULL DEFAULT 0
                         CHECK (fence_token >= 0),
    claimed_by       VARCHAR(128) NULL,
    last_http_status INT NULL,
    last_error_code  VARCHAR(64) NULL,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at     TIMESTAMPTZ NULL,
    CONSTRAINT uq_deliveries_endpoint_idempotency UNIQUE (endpoint_id, idempotency_key)
) WITH (
    fillfactor = 80,
    autovacuum_vacuum_scale_factor = 0.02,
    autovacuum_analyze_scale_factor = 0.01
);

-- Covering partial indexes over active queue rows only; completed DELIVERED/FAILED/DLQ rows are excluded.
CREATE INDEX idx_deliveries_pending_claim
    ON deliveries (next_attempt_at, endpoint_id, created_at, id)
    WHERE status = 'PENDING';

CREATE INDEX idx_deliveries_endpoint_pending_fifo
    ON deliveries (endpoint_id, next_attempt_at, created_at, id)
    WHERE status = 'PENDING';

CREATE INDEX idx_deliveries_inflight_lease
    ON deliveries (lease_until)
    WHERE status = 'IN_FLIGHT';

CREATE INDEX idx_deliveries_endpoint_inflight
    ON deliveries (endpoint_id)
    WHERE status = 'IN_FLIGHT';

CREATE TABLE delivery_attempts (
    id               BIGSERIAL PRIMARY KEY,
    delivery_id      UUID NOT NULL REFERENCES deliveries(id),
    endpoint_id      UUID NOT NULL REFERENCES endpoints(id),
    attempt_number   INT NOT NULL CHECK (attempt_number > 0),
    fence_token      BIGINT NOT NULL CHECK (fence_token >= 0),
    worker_id        VARCHAR(128) NOT NULL,
    outcome          VARCHAR(32) NOT NULL
                         CHECK (outcome IN (
                             'DELIVERED',
                             'HTTP_ERROR',
                             'RATE_LIMITED',
                             'TIMEOUT',
                             'CONNECTION_ERROR',
                             'SSRF_BLOCKED',
                             'RESPONSE_TOO_LARGE',
                             'STALE_FENCE_REJECTED',
                             'LEASE_EXPIRED'
                         )),
    http_status      INT NULL,
    duration_ms      BIGINT NOT NULL CHECK (duration_ms >= 0),
    error_message    TEXT NULL,
    response_snippet TEXT NULL,
    attempted_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_delivery_attempts_delivery
    ON delivery_attempts (delivery_id, attempt_number);

CREATE INDEX idx_delivery_attempts_endpoint_time
    ON delivery_attempts (endpoint_id, attempted_at DESC);
