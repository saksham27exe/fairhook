# FairHook

[![CI](https://github.com/saksham27exe/fairhook/actions/workflows/ci.yml/badge.svg)](https://github.com/saksham27exe/fairhook/actions/workflows/ci.yml) [![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

> A multi-tenant **webhook delivery engine** in Java 21 + Spring Boot + PostgreSQL that keeps one slow, failing or malicious customer endpoint from starving everyone else, with **no message broker and no Docker**.

FairHook accepts events from your application and delivers them as signed HTTP `POST` requests to your customers' servers. It uses PostgreSQL itself as the work queue: fair round-robin claiming with `FOR UPDATE SKIP LOCKED`, leases with **fencing tokens** for crash safety, **virtual threads** with semaphore **bulkheads**, a **circuit breaker shared through the database**, retries with jittered exponential backoff, a dead-letter queue, HMAC-SHA256 signatures and DNS-rebinding-proof **SSRF** defence.

New to these ideas? Read the illustrated beginner's guide first: [`docs/guide/FairHook-Explained.pdf`](docs/guide/FairHook-Explained.pdf).

---

## Contents

1. [The problem](#1-the-problem)
2. [What FairHook does](#2-what-fairhook-does)
3. [Architecture](#3-architecture)
4. [How it works](#4-how-it-works)
5. [Data model](#5-data-model)
6. [REST API](#6-rest-api)
7. [Configuration](#7-configuration)
8. [Metrics](#8-metrics)
9. [Getting started (Windows, no Docker)](#9-getting-started-windows-no-docker)
10. [Testing](#10-testing)
11. [Benchmarks](#11-benchmarks)
12. [Design decisions and trade-offs](#12-design-decisions-and-trade-offs)
13. [Known limitations and roadmap](#13-known-limitations-and-roadmap)
14. [Project layout](#14-project-layout)

---

## 1. The problem

Payment, commerce and developer platforms (Stripe, Razorpay, Shopify, GitHub) notify their customers about events by calling a URL the customer registered: a **webhook**. Sending one is easy. Sending millions to thousands of independent servers is not, because those servers are outside your control:

| What goes wrong | Effect in a naive "one queue + thread pool" sender |
|---|---|
| One customer's server hangs for 30 s | All worker threads end up waiting on it; healthy customers queue behind it (**head-of-line blocking / noisy neighbour**) |
| A worker crashes mid-delivery | The job is stuck "in progress" forever |
| A worker freezes (GC pause, laptop sleep) and wakes up late | It overwrites a newer result with a stale one |
| The producer retries a request after a network blip | The customer receives the event twice |
| A server drips one byte every few seconds (slow-loris) or returns gigabytes | Threads and memory are exhausted |
| A customer is down for hours | Endless retries waste capacity |
| A "customer" registers `http://169.254.169.254/` or `http://localhost:5432` | Your sender attacks your own infrastructure (**SSRF**) |

FairHook addresses each of these explicitly.

## 2. What FairHook does

- **Idempotent ingestion:** `POST /events` with an idempotency key; duplicates are absorbed by a unique constraint (`ON CONFLICT DO NOTHING`), and the producer gets `202 Accepted` immediately.
- **Postgres as the queue:** no Kafka, RabbitMQ or Redis. Partial indexes keep the active part of the queue small and fast.
- **Fair claiming:** each poll takes at most `per-endpoint-cap` deliveries per endpoint and orders them with two-level round-robin, **tenants first, then each tenant's endpoints**, so registering more endpoints doesn't buy a tenant a bigger share. It respects each endpoint's `max_in_flight`, and locks rows with `FOR UPDATE SKIP LOCKED` so concurrent workers never collide.
- **Leases and fencing tokens:** every claim gets a time-limited lease and a fresh `fence_token`; all writes are compare-and-set on that token, so a late "zombie" worker can never overwrite newer state. A reaper rescues expired leases.
- **Virtual threads with bulkheads:** one virtual thread per delivery, bounded by a worker-wide semaphore (backpressure) and a non-blocking per-endpoint semaphore.
- **Hardened HTTP client:** 2 s connect timeout, 5 s hard wall-clock deadline, 64 KB response cap, redirects disabled, no automatic retries.
- **Retries:** exponential backoff with full jitter, `Retry-After` support for `429`, fail-fast on non-retryable `4xx`, dead-letter queue (`DLQ`) after `max_attempts`.
- **DB-shared circuit breaker:** `CLOSED → OPEN → HALF_OPEN` stored on the endpoint row, so every worker JVM agrees; one probe delivery at a time while half-open.
- **Signed webhooks:** HMAC-SHA256 over the exact payload bytes with id and timestamp headers.
- **SSRF defence:** resolve DNS once, reject private/loopback/link-local/metadata/CGNAT/ULA/NAT64/6to4/Teredo/IPv4-mapped addresses, connect to the validated IP only.
- **Full audit trail and metrics:** every attempt is an immutable row; Micrometer metrics are exposed for Prometheus.

## 3. Architecture

```mermaid
flowchart LR
    P["Producer app"] -->|"POST /events"| API["Ingestion API<br/>(Spring MVC on virtual threads)"]
    API -->|"INSERT ... ON CONFLICT DO NOTHING"| DB[("PostgreSQL<br/>endpoints · deliveries · delivery_attempts")]

    subgraph W["Each worker JVM (run 1..N copies)"]
        CL["FairClaimer<br/>1 platform thread, polls every 50 ms<br/>reserves global permits first"]
        VT["WebhookDispatcher<br/>virtual thread per delivery<br/>global Semaphore + per-endpoint bulkhead"]
        HC["ApacheWebhookHttpClient<br/>PinningDnsResolver · HMAC · 2 s / 5 s / 64 KB"]
        REC["DeliveryOutcomeRecorder<br/>fenced commit + circuit breaker"]
        RP["LeaseReaper<br/>every 5 s"]
        CL --> VT --> HC
        VT --> REC
    end

    CL -->|"fair batch: LATERAL + ROW_NUMBER<br/>+ FOR UPDATE SKIP LOCKED"| DB
    HC -->|"signed POST, no redirects"| T["Customer endpoints"]
    REC -->|"UPDATE ... WHERE fence_token = ?"| DB
    RP -->|"expired IN_FLIGHT → PENDING/DLQ<br/>fence_token + 1"| DB
```

Workers share nothing except the database. Run one, or several on different ports; they coordinate entirely through row locks, leases and fence tokens.

### Delivery lifecycle

```mermaid
stateDiagram-v2
    [*] --> PENDING: POST /events
    PENDING --> IN_FLIGHT: claimed (lease + fence_token++)
    IN_FLIGHT --> DELIVERED: 2xx
    IN_FLIGHT --> PENDING: 5xx / timeout / 429 / connection error (backoff)
    IN_FLIGHT --> PENDING: lease expired (reaper, fence_token++)
    IN_FLIGHT --> PENDING: endpoint bulkhead full (handed back, not an attempt)
    IN_FLIGHT --> FAILED: non-retryable 4xx / 3xx / SSRF blocked
    IN_FLIGHT --> DLQ: attempts exhausted
    DELIVERED --> [*]
    FAILED --> [*]
    DLQ --> [*]
```

## 4. How it works

### 4.1 Ingestion and idempotency

`EventIngestionController` reads the body with a hard size cap, and `RawEventRequestParser` extracts `endpointId`, `idempotencyKey` and `eventType`, then **slices the exact bytes** of `payload` out of the request without re-serialising it (≤ 256 KB). That matters because the signature is computed over those bytes.

```sql
INSERT INTO deliveries (id, endpoint_id, idempotency_key, event_type, payload, content_type, status)
VALUES (...)
ON CONFLICT (endpoint_id, idempotency_key) DO NOTHING
RETURNING ...;
```

If nothing is returned, the existing row is looked up and returned with `"deduplicated": true`. Because the database enforces uniqueness, this holds even when duplicates arrive concurrently (`EndpointAndIngestionIT.concurrentDuplicateEventsProduceExactlyOneRow`). A disabled endpoint returns `409 Conflict`.

### 4.2 Fair claiming with `SKIP LOCKED`

`FairClaimer` runs one platform thread per worker. Every `poll-interval` (50 ms) it:

1. Reserves up to `batch-size` permits from the worker's global semaphore (**backpressure**: never claim work you can't start).
2. Runs `DeliveryRepository.claimClosedBatch()`:
   - eligible endpoints = `ACTIVE`, circuit `CLOSED`, current `IN_FLIGHT` count `< max_in_flight`;
   - per endpoint, a `CROSS JOIN LATERAL` scans at most `min(per-endpoint-cap, max_in_flight - inflight)` due `PENDING` rows (oldest first, served by a partial index);
   - two-level **round-robin**: `ROW_NUMBER() OVER (PARTITION BY endpoint_id)` ranks rows within each endpoint, then `ROW_NUMBER() OVER (PARTITION BY tenant_id ORDER BY that rank)` interleaves a tenant's endpoints, and the batch is ordered by the tenant rank. Every tenant's 1st delivery comes before any tenant's 2nd, so a tenant with 10 endpoints gets the same share of a busy batch as a tenant with 1;
   - the chosen rows are locked with `FOR UPDATE OF d SKIP LOCKED`, re-checked for `status = 'PENDING'`, and flipped to `IN_FLIGHT` with `lease_until = now() + lease` and `fence_token = fence_token + 1`.
3. Claims up to 10 half-open circuit probes with any leftover permits (see 4.7), returns unused permits, and hands each claimed delivery to the dispatcher.

**Why concurrent claimers can't exceed `max_in_flight`:** every claimer takes an endpoint's *oldest* due rows first. A claimer working from a slightly stale `IN_FLIGHT` count therefore picks the same rows a concurrent claimer just took, and those are skipped (locked) or filtered out (no longer `PENDING`). It can only add as many rows as its own count allows. `ClaimConcurrencyIT` stress-tests this with 8 racing claimers.

### 4.3 Leases, the reaper and fencing tokens

```mermaid
sequenceDiagram
    participant W1 as Worker 1
    participant DB as PostgreSQL
    participant R as LeaseReaper
    participant W2 as Worker 2
    W1->>DB: claim #7 → IN_FLIGHT, fence_token=1, lease 30 s
    Note over W1: freezes (GC pause / suspend)
    R->>DB: lease expired → PENDING, fence_token=2, attempt logged LEASE_EXPIRED
    W2->>DB: claim #7 → fence_token=3
    W2->>DB: UPDATE … WHERE fence_token=3 → DELIVERED (1 row)
    Note over W1: wakes up with a stale result
    W1->>DB: UPDATE … WHERE fence_token=1 → 0 rows
    Note over DB: stale write discarded, logged STALE_FENCE_REJECTED
```

Every state change after a claim (`commitDelivered`, `commitRetry`, `commitTerminalFailure`, `releaseClaim`) is guarded by `WHERE id = ? AND fence_token = ? AND status = 'IN_FLIGHT'`. When a stale write matches 0 rows, the circuit-breaker counters are left untouched too.

Fencing protects the **database state**; it cannot recall an HTTP request already sent. Delivery is therefore **at-least-once**, and the stable `X-Webhook-Id` header lets consumers de-duplicate.

### 4.4 Dispatching: virtual threads and bulkheads

`WebhookDispatcher` runs each delivery on `Executors.newVirtualThreadPerTaskExecutor()`. Concurrency is bounded twice:

| Limit | Default | Purpose |
|---|---|---|
| Global semaphore (`dispatcher.max-in-flight`) | 200 per worker | Bounds sockets, memory and DB writes per JVM |
| Per-endpoint bulkhead (`PerEndpointBulkhead`) | endpoint `max_in_flight` | One endpoint can't occupy more than its share of a worker |

The per-endpoint bulkhead **never blocks**. A delivery reaching the dispatcher already holds a lease and a global permit, so waiting would burn the lease and park a global permit behind a slow endpoint, recreating head-of-line blocking. If the bulkhead is full (which happens when a lease was reclaimed while the old HTTP call is still running locally), the delivery is handed back with `releaseClaim()` (fenced, not counted as an attempt, eligible again after 250 ms), and `fairhook.dispatcher.bulkhead.requeued` is incremented.

`VirtualThreadPinningIT` records JFR `jdk.VirtualThreadPinned` events across 160 concurrent deliveries and asserts there are none.

### 4.5 The outbound HTTP client

`ApacheWebhookHttpClient` (Apache HttpClient 5):

| Protection | Setting |
|---|---|
| Connect timeout | 2 s |
| Total wall-clock deadline | 5 s: a scheduled task calls `HttpPost.cancel()`, defeating slow-loris drips that never trip a socket timeout |
| Response body cap | 64 KB, read in a stream; the first 1 KB is kept as a snippet for the audit log |
| Redirects | disabled (`3xx` is treated as non-retryable) |
| Automatic retries | disabled (FairHook owns retry policy) |
| DNS | `PinningDnsResolver` (see 4.9) |

Response classification:

| Response | Outcome | Next step |
|---|---|---|
| `2xx` | `DELIVERED` | done |
| `429` | `RATE_LIMITED` | retry after `Retry-After` (seconds or HTTP date, capped by `max-retry-after`), else backoff |
| `5xx` | `HTTP_ERROR` | retry with backoff, counts toward circuit breaker |
| timeout / connection error / body > 64 KB | `TIMEOUT` / `CONNECTION_ERROR` / `RESPONSE_TOO_LARGE` | retry with backoff, counts toward circuit breaker |
| other `4xx`, `3xx` | `HTTP_ERROR` | `FAILED`, no retry |
| blocked address | `SSRF_BLOCKED` | `FAILED`, no retry, does not trip the breaker |

### 4.6 Retries, backoff and the DLQ

`BackoffCalculator` uses **full jitter**: `delay = random(0, min(max-delay, base-delay × 2^(attempt-1)))`, with base 500 ms and max 60 s. Randomising the whole interval spreads out retry storms when many deliveries fail at once. When `attempt_count` reaches the endpoint's `max_attempts` (default 8), the delivery moves to `DLQ` and is kept for inspection, never deleted.

### 4.7 Circuit breaker shared through PostgreSQL

```mermaid
stateDiagram-v2
    CLOSED --> OPEN: failure-threshold (5) consecutive failures
    OPEN --> HALF_OPEN: cooldown (30 s) elapsed and work is due
    HALF_OPEN --> CLOSED: probe succeeds (or clean non-retryable 4xx)
    HALF_OPEN --> OPEN: probe fails
    HALF_OPEN --> HALF_OPEN: probe lease expired, re-probe
```

State lives on the `endpoints` row (`circuit_state`, `consecutive_failures`, `cooldown_until`, `half_open_probe_until`), so all worker JVMs see the same breaker. The fair claim only considers `CLOSED` endpoints. `claimHalfOpenProbes()` locks cooled-down endpoints with `FOR UPDATE OF e SKIP LOCKED`, promotes each to `HALF_OPEN` with a `half_open_probe_until` lease, and claims one probe delivery per endpoint; no other worker can probe it until that lease expires. Breaker updates happen in the same transaction as the fenced delivery commit.

### 4.8 Webhook signatures

Every request carries:

| Header | Value |
|---|---|
| `X-Webhook-Id` | delivery UUID, the same on every retry (use it to de-duplicate) |
| `X-Webhook-Timestamp` | Unix seconds when this attempt was signed (reject old ones to stop replays) |
| `X-Webhook-Signature` | `v1=` + lowercase hex `HMAC-SHA256(secret, id + "." + timestamp + "." + rawBody)` |

Consumer-side verification (Java):

```java
Mac mac = Mac.getInstance("HmacSHA256");
mac.init(new SecretKeySpec(secret.getBytes(UTF_8), "HmacSHA256"));
mac.update((id + "." + timestamp + ".").getBytes(UTF_8));
String expected = "v1=" + HexFormat.of().formatHex(mac.doFinal(rawBody));
boolean valid = MessageDigest.isEqual(expected.getBytes(UTF_8), signatureHeader.getBytes(UTF_8))
        && Math.abs(Instant.now().getEpochSecond() - Long.parseLong(timestamp)) <= 300;
```

### 4.9 SSRF defence

Endpoint URLs must be `http`/`https` with a host and no `user:pass@`. At delivery time, `PinningDnsResolver` resolves the host **once**, rejects the request if **any** returned address is blocked by `IpAddressPolicy`, and hands those exact `InetAddress` objects to the connection, so there is no second lookup an attacker could rebind. Blocked ranges include:

- `0.0.0.0/8`, `10/8`, `100.64/10` (CGNAT), `127/8`, `169.254/16` (link-local / cloud metadata), `172.16/12`, `192.168/16`
- test, benchmark and reserved ranges, and multicast
- IPv6 `::`, `::1`, `fc00::/7`, `fe80::/10`, `ff00::/8` and `2001:db8::/32`
- 6to4 `2002::/16`, Teredo `2001::/32`, and NAT64 / IPv4-mapped / IPv4-compatible addresses wrapping a blocked IPv4

Redirects are disabled, so a `302` to an internal address can't bypass the check. For local testing against `127.0.0.1`, start the worker with `fairhook.ssrf.block-private-networks=false`.

## 5. Data model

Schema: [`src/main/resources/db/migration/V1__init.sql`](src/main/resources/db/migration/V1__init.sql), applied by Flyway on startup.

```mermaid
erDiagram
    endpoints ||--o{ deliveries : "receives"
    deliveries ||--o{ delivery_attempts : "audited by"
    endpoints {
        uuid id PK
        varchar tenant_id
        text url
        varchar signing_secret
        varchar status "ACTIVE or DISABLED"
        int max_in_flight "default 10"
        int max_attempts "default 8"
        varchar circuit_state "CLOSED, OPEN, HALF_OPEN"
        int consecutive_failures
        timestamptz cooldown_until
        timestamptz half_open_probe_until
    }
    deliveries {
        uuid id PK
        uuid endpoint_id FK
        varchar idempotency_key "unique with endpoint_id"
        bytea payload "exact bytes"
        varchar status
        int attempt_count
        timestamptz next_attempt_at
        timestamptz lease_until
        bigint fence_token
        varchar claimed_by
    }
    delivery_attempts {
        bigint id PK
        uuid delivery_id FK
        int attempt_number
        bigint fence_token
        varchar worker_id
        varchar outcome
        int http_status
        bigint duration_ms
        text response_snippet
    }
```

- **Hot vs cold:** `deliveries` holds only mutable dispatch state; history goes to the append-only `delivery_attempts` table.
- **Partial indexes** cover only `PENDING` (claim order, per-endpoint FIFO) and `IN_FLIGHT` (lease expiry, per-endpoint count) rows, so millions of finished rows don't slow claiming.
- `deliveries` uses `fillfactor = 80` (room for HOT updates) and aggressive autovacuum (`scale_factor 0.02 / 0.01`), because the table is update-heavy.

## 6. REST API

| Method and path | Purpose |
|---|---|
| `POST /endpoints` | Register an endpoint: `tenantId`, `url`, optional `signingSecret` (generated if omitted), `maxInFlight` (1–500), `maxAttempts` (1–50). Returns `201` including the secret (shown once). |
| `GET /endpoints?tenantId=&limit=` | List endpoints (secret masked) with live circuit state |
| `GET /endpoints/{id}` | One endpoint |
| `PATCH /endpoints/{id}` | Change `status`, `maxInFlight`, `maxAttempts`, or `resetCircuit: true` |
| `POST /events` | Ingest `{ endpointId, idempotencyKey, eventType, payload }` (payload ≤ 256 KB). Returns `202` with `deliveryId` and `deduplicated` |
| `GET /deliveries?endpointId=&status=&limit=` | List deliveries |
| `GET /deliveries/{id}` | Delivery details plus its full attempt history |
| `GET /actuator/health`, `/actuator/metrics`, `/actuator/prometheus` | Health and metrics |

Errors are JSON with a code: `400 BAD_REQUEST` / `VALIDATION_ERROR`, `404 NOT_FOUND`, `409 CONFLICT` (disabled endpoint), `413 PAYLOAD_TOO_LARGE`.

Example:

```powershell
$ep = Invoke-RestMethod -Method Post -Uri http://localhost:8080/endpoints -ContentType application/json `
  -Body '{"tenantId":"acme","url":"https://acme.example/webhooks","maxInFlight":5,"maxAttempts":5}'

Invoke-RestMethod -Method Post -Uri http://localhost:8080/events -ContentType application/json `
  -Body (@{ endpointId = $ep.id; idempotencyKey = "order-123-paid"; eventType = "payment.captured";
            payload = @{ order = 123; amount = 500; currency = "INR" } } | ConvertTo-Json)

Invoke-RestMethod "http://localhost:8080/deliveries?endpointId=$($ep.id)"
```

## 7. Configuration

All settings live in [`application.yml`](src/main/resources/application.yml) and can be overridden with `--fairhook.x.y=...` or environment variables.

| Property | Default | Meaning |
|---|---|---|
| `fairhook.worker-id` | `worker-<uuid>` | Identity written to `claimed_by` and the audit log |
| `fairhook.ingestion.max-payload-bytes` | `262144` | Max `payload` size (256 KB) |
| `fairhook.claimer.enabled` | `true` | Run the claim loop on this JVM |
| `fairhook.claimer.poll-interval` | `50ms` | Sleep between polls (skipped while a full batch is draining) |
| `fairhook.claimer.batch-size` | `50` | Max deliveries claimed per poll |
| `fairhook.claimer.per-endpoint-cap` | `5` | Max deliveries per endpoint per poll |
| `fairhook.claimer.lease-duration` | `30s` | Lease length; keep it well above the HTTP deadline |
| `fairhook.dispatcher.max-in-flight` | `200` | Global concurrent deliveries per worker |
| `fairhook.reaper.enabled` / `interval` / `batch-size` | `true` / `5s` / `100` | Expired-lease reclamation |
| `fairhook.retry.base-delay` / `max-delay` | `500ms` / `60s` | Backoff curve |
| `fairhook.retry.max-retry-after` | `300s` | Cap on honoured `Retry-After` |
| `fairhook.circuit-breaker.failure-threshold` | `5` | Consecutive failures to open |
| `fairhook.circuit-breaker.open-duration` | `30s` | Cooldown before a probe |
| `fairhook.circuit-breaker.half-open-probe-lease` | `30s` | How long one probe owns the half-open slot |
| `fairhook.http-client.connect-timeout` / `request-timeout` | `2s` / `5s` | Connect and total deadline |
| `fairhook.http-client.max-response-bytes` | `65536` | Response cap |
| `fairhook.http-client.max-connections-total` / `-per-route` | `256` / `64` | Connection pool |
| `fairhook.ssrf.block-private-networks` | `true` | SSRF policy (disable only for local testing) |
| `spring.datasource.*` | `localhost:5432/fairhook`, user `fairhook` | Database (env: `SPRING_DATASOURCE_URL`, `_USERNAME`, `_PASSWORD`) |
| `FAIRHOOK_DB_POOL_SIZE` | `20` | Hikari pool size |

## 8. Metrics

Exposed at `/actuator/prometheus` (Micrometer):

| Metric | Tags | Meaning |
|---|---|---|
| `fairhook_events_ingested_total` | `deduplicated` | Accepted vs de-duplicated events |
| `fairhook_claimer_claimed_total` | `kind=closed / half_open_probe` | Deliveries claimed |
| `fairhook_claimer_batch_size` | – | Distribution of non-empty batch sizes |
| `fairhook_dispatcher_inflight` | – | Deliveries executing on this worker (gauge) |
| `fairhook_dispatcher_bulkhead_requeued_total` | – | Deliveries handed back because their endpoint bulkhead was full |
| `fairhook_delivery_attempts_total` | `outcome` | Attempts by outcome |
| `fairhook_delivery_duration_seconds` | `outcome` | Attempt latency histogram |
| `fairhook_fenced_commits_rejected_total` | – | Stale writes blocked by fencing |
| `fairhook_leases_reclaimed_total` | – | Leases rescued by the reaper |
| `fairhook_circuit_transitions_total` | `to_state` | Circuit-breaker transitions |

## 9. Getting started (Windows, no Docker)

**Requirements:** JDK 21 (point `JAVA_HOME` at it). Maven is not needed, because the wrapper (`mvnw.cmd`) downloads it. PostgreSQL is only needed for the manual multi-worker run; tests bring their own.

```powershell
$env:JAVA_HOME = "<path to your JDK 21>"
```

### Run the tests

```powershell
.\mvnw.cmd test
```

Tests start a real PostgreSQL through [Zonky embedded-postgres](https://github.com/zonkyio/embedded-postgres), so no install and no Docker are needed.

### Run the benchmarks

```powershell
.\scripts\run-benchmarks.ps1      # results: target\benchmark-results.txt
```

### Run two workers against a native PostgreSQL

1. Create the database (PostgreSQL 16/17 installed natively):
   ```powershell
   .\scripts\setup-postgres.ps1 -PostgresBin "C:\Program Files\PostgreSQL\17\bin"
   ```
2. Build the jar:
   ```powershell
   .\mvnw.cmd package -DskipTests
   ```
3. Start the mock customer server (terminal 1). Each tenant path `/t/<tenant>` can be switched between `OK`, `SLOW`, `TARPIT`, `SLOW_LORIS`, `OVERSIZED`, `HTTP_500`, `HTTP_429` and `HTTP_400` via `/admin/mode?tenant=acme&mode=TARPIT&delayMs=3000`:
   ```powershell
   .\scripts\run-mock-server.ps1 -Port 9090
   ```
4. Start two workers (terminals 2 and 3). `-BlockPrivateNetworks $false` is only for delivering to the local mock:
   ```powershell
   .\scripts\run-worker.ps1 -Port 8080 -WorkerId worker-1 -BlockPrivateNetworks $false
   .\scripts\run-worker.ps1 -Port 8081 -WorkerId worker-2 -BlockPrivateNetworks $false
   ```
5. Register an endpoint pointing at `http://127.0.0.1:9090/t/acme` and send events (see [REST API](#6-rest-api)). Try killing a worker with `taskkill /F /PID <pid>`, or freezing one with Sysinternals `pssuspend <pid>`, mid-burst.

> If `mvnw package` fails at `repackage` with "Unable to rename … .jar", a running worker is locking the jar. Stop it first.

## 10. Testing

33 tests run by default (also on every push via GitHub Actions), plus 3 benchmark tests tagged `benchmark`. One of them, the process-freeze test, needs `SIGSTOP` and so runs on Linux/macOS (and in CI) but is skipped on Windows.

| Test | What it proves |
|---|---|
| `SchemaMigrationIT` | Flyway applies the tables and partial indexes on a real Postgres |
| `EndpointAndIngestionIT` | Endpoint create/list/update; idempotent ingestion storing exact bytes; concurrent duplicates produce exactly one row; oversized payloads and disabled/unknown endpoints rejected |
| `RawEventRequestParserTest` | Exact-byte payload extraction regardless of field order; size limit; malformed input |
| `FairClaimAndDispatchIT` | HMAC over exact bytes; a slow endpoint doesn't starve a healthy one and `max_in_flight` is respected; slow-loris deadline and response cap (→ DLQ); lease reaper + fenced commit rejection |
| `ClaimConcurrencyIT` | 8 racing claimers never push an endpoint over `max_in_flight` |
| `TenantFairClaimIT` | a tenant with 10 endpoints gets the same share of a contended batch as a tenant with 1; a lone tenant still fills the batch |
| `BulkheadRequeueIT` | A full endpoint bulkhead hands the delivery back immediately instead of blocking (fails on the old blocking implementation) |
| `CircuitBreakerAndSsrfIT` | Breaker state shared across workers through `OPEN → HALF_OPEN → CLOSED`; cloud-metadata and loopback targets blocked at connect time without retrying or tripping the breaker |
| `SsrfDefenseTest` | Public addresses allowed; mixed public/private DNS answers fail closed; single pinned lookup |
| `MultiWorkerChaosIT` | Two worker contexts on one DB: one crashes mid-burst and all leases are recovered with zero loss; a paused worker's stale commit is rejected |
| `MultiProcessChaosIT` | Real separate worker JVMs. **Kill:** a worker is hard-killed (`kill -9` / `TerminateProcess`) after a request reached the customer; every event is still delivered, the survivor reaps the leases, and the interrupted request is re-sent with the same `X-Webhook-Id` (at-least-once). **Freeze:** a worker is `SIGSTOP`ped with 4 deliveries in flight, the other worker reaps and delivers them, then `SIGCONT`; all 4 late commits are rejected by the fence token and no delivered row is overwritten |
| `VirtualThreadPinningIT` | Zero JFR `VirtualThreadPinned` events under 160 concurrent deliveries |
| `BackoffCalculatorTest`, `WebhookSignerTest` | Full-jitter bounds, numeric and HTTP-date `Retry-After` parsing, signature over exact bytes |
| `MetricsEndpointIT` | Actuator health and Prometheus metrics exposed |
| `FairhookBenchmarkTest` (tag `benchmark`) | The three benchmarks below |

## 11. Benchmarks

Measured on a Windows 11 laptop (Java 21.0.2, Spring Boot 4.2.0, embedded PostgreSQL 14) against the in-process `MockWebhookServer` on localhost, via `.\scripts\run-benchmarks.ps1`. Two runs are shown: 30 Nov 2026, and 1 Dec 2026 after the bulkhead fix.

| Benchmark | Scenario | Baseline | FairHook (run 1 / run 2) |
|---|---|---|---|
| **Noisy neighbour** | 320 events, 10 tenants: 40 to a 3 s tarpit, 40 to an HTTP 500 endpoint, 240 healthy (5 ms) | Naive 16-thread FIFO pool: healthy p99 **6,817 / 6,776 ms** | Healthy p99 **96 / 84 ms** (~70–80× lower); failing tenant's circuit opened; tarpit tenant capped at 4/4 concurrent |
| **Virtual threads vs fixed pool** | 300 deliveries to endpoints taking 350 ms, 20 endpoints | 20 platform threads: 55.4 / 56.6 req/s | 293.5 / 291.8 req/s (~5.2×), 36 peak JVM threads |
| **Pause and crash** | 100 events, 2 workers; worker 1 stalls past its lease, then stops | – | 100/100 delivered, 0 lost, 1 lease reclaimed, 1 stale commit rejected, recovery 551 / 510 ms |

**How to read these honestly:**
- They are single-machine, localhost numbers against a mock; real-network latencies will differ.
- The throughput gain mostly reflects running 200 concurrent deliveries instead of 20; virtual threads are what make 200 (or 10,000) cheap.
- The crash and pause scenarios run both in-JVM (`MultiWorkerChaosIT`) and with real separate worker processes (`MultiProcessChaosIT`), all on one machine against one local PostgreSQL.

## 12. Design decisions and trade-offs

- **PostgreSQL instead of a broker:** one fewer system to run and monitor. A producer can insert its business row and the webhook in **one ACID transaction** (no dual-write gap), and `SKIP LOCKED` handles thousands of jobs per second with partial indexes. The trade-off is less raw throughput than Kafka at very large scale.
- **Polling instead of `LISTEN/NOTIFY`:** polling every 50 ms is simple and robust to missed notifications; the loop skips the sleep while full batches keep draining. `LISTEN/NOTIFY` wake-ups are a planned optimisation.
- **Fencing tokens on top of `SKIP LOCKED`:** row locks only last for the claim transaction; the HTTP call happens outside any lock. Tokens make every later write safe against paused or partitioned workers.
- **At-least-once, not exactly-once:** exactly-once delivery over HTTP to third parties is impossible in general. FairHook guarantees no loss and gives consumers a stable id to de-duplicate.
- **Semaphores with virtual threads:** threads are cheap; sockets, memory, DB connections and customers' capacity are not.
- **Non-blocking bulkhead:** a delivery that can't get its endpoint permit is requeued rather than parked, because parking would hold a lease and a global permit hostage.
- **Breaker state in the DB:** every worker agrees without gossip. The cost is a write to the endpoint row on failures (a potential hot row for very busy failing endpoints).

## 13. Known limitations and roadmap

- [x] Multi-process chaos test: separate worker JVMs, hard-killed and frozen with `SIGSTOP`/`SIGCONT`.
- [ ] `LISTEN/NOTIFY` to wake claimers on new events instead of fixed polling.
- [ ] Time-partition or archive `deliveries` and `delivery_attempts` for long-running deployments.
- [ ] Manual DLQ replay endpoint.
- [ ] Per-tenant rate limits (token bucket) in addition to concurrency limits.
- [ ] Endpoint signing-secret rotation with dual signatures during rollover.
- [ ] Authentication on the admin and ingestion APIs (intentionally out of scope for now).
- Hot-row note: circuit-breaker updates write to the endpoint row on every failure; fine at this scale, worth batching at very high failure rates.

## 14. Project layout

```
src/main/java/io/fairhook/
├── api/          REST controllers, raw payload parser, error handling
├── service/      endpoint + ingestion services, URL validation
├── repository/   all SQL: claim, fenced commits, reaper, release, queries
├── delivery/     FairClaimer, WebhookDispatcher, PerEndpointBulkhead, ApacheWebhookHttpClient,
│                 DeliveryOutcomeRecorder, BackoffCalculator, LeaseReaper,
│                 PostgresCircuitBreakerService, WebhookSigner
├── security/     PinningDnsResolver, IpAddressPolicy (SSRF)
├── domain/       records and enums (DeliveryStatus, CircuitState, AttemptOutcome, ...)
├── config/       FairhookProperties (typed application.yml)
├── metrics/      FairhookMetrics (Micrometer)
└── mock/         MockWebhookServer (OK / SLOW / TARPIT / SLOW_LORIS / OVERSIZED / HTTP_500 / HTTP_429 / HTTP_400)
src/main/resources/
├── application.yml
└── db/migration/V1__init.sql
src/test/java/io/fairhook/   unit, integration, chaos, pinning and benchmark tests
scripts/                     setup-postgres, run-worker, run-mock-server, run-benchmarks (PowerShell)
docs/guide/                  FairHook-Explained.pdf: illustrated beginner's guide
```

**Stack:** Java 21 · Spring Boot 4.2 (Web MVC, JDBC, Actuator, Validation) · PostgreSQL 14+ · Flyway · Apache HttpClient 5 · Micrometer/Prometheus · JUnit 5, AssertJ, Awaitility · Zonky embedded-postgres.

## License

[MIT](LICENSE)
