package io.fairhook.domain;

public enum AttemptOutcome {
    DELIVERED,
    HTTP_ERROR,
    RATE_LIMITED,
    TIMEOUT,
    CONNECTION_ERROR,
    SSRF_BLOCKED,
    RESPONSE_TOO_LARGE,
    STALE_FENCE_REJECTED,
    LEASE_EXPIRED
}
