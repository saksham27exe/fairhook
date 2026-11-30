package io.fairhook.delivery;

import io.fairhook.config.FairhookProperties;
import io.fairhook.domain.AttemptOutcome;
import io.fairhook.domain.ClaimedDelivery;
import io.fairhook.security.SsrfBlockedException;
import jakarta.annotation.PreDestroy;
import org.apache.hc.client5.http.DnsResolver;
import org.apache.hc.client5.http.SystemDefaultDnsResolver;
import org.apache.hc.client5.http.classic.methods.HttpPost;
import org.apache.hc.client5.http.config.ConnectionConfig;
import org.apache.hc.client5.http.config.RequestConfig;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.client5.http.impl.classic.HttpClients;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManager;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManagerBuilder;
import org.apache.hc.core5.http.ContentType;
import org.apache.hc.core5.http.Header;
import org.apache.hc.core5.http.HttpEntity;
import org.apache.hc.core5.http.io.entity.ByteArrayEntity;
import org.apache.hc.core5.pool.PoolConcurrencyPolicy;
import org.apache.hc.core5.util.Timeout;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Component;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Outbound webhook HTTP client backed by Apache HttpClient 5 with:
 * <ul>
 *     <li>Redirects disabled (prevents redirect-based SSRF)</li>
 *     <li>Pluggable {@link DnsResolver} for single-lookup IP pinning</li>
 *     <li>Hard wall-clock request deadline cancelling slow-loris responses</li>
 *     <li>Streaming response body cap (default 64 KB) to prevent memory exhaustion</li>
 *     <li>HMAC-SHA256 request signatures over exact payload bytes</li>
 * </ul>
 */
@Component
public class ApacheWebhookHttpClient implements WebhookHttpClient, AutoCloseable {

    private static final int MAX_SNIPPET_BYTES = 1024;

    private final FairhookProperties properties;
    private final PoolingHttpClientConnectionManager connectionManager;
    private final CloseableHttpClient httpClient;
    private final ScheduledExecutorService deadlineScheduler;

    public ApacheWebhookHttpClient(
            FairhookProperties properties,
            ObjectProvider<DnsResolver> dnsResolverProvider
    ) {
        this.properties = properties;
        DnsResolver dnsResolver = dnsResolverProvider.getIfAvailable(() -> SystemDefaultDnsResolver.INSTANCE);

        Timeout connectTimeout = Timeout.of(properties.getHttpClient().getConnectTimeout());
        Timeout requestTimeout = Timeout.of(properties.getHttpClient().getRequestTimeout());

        ConnectionConfig connectionConfig = ConnectionConfig.custom()
                .setConnectTimeout(connectTimeout)
                .setSocketTimeout(requestTimeout)
                .build();

        this.connectionManager = PoolingHttpClientConnectionManagerBuilder.create()
                .setDnsResolver(dnsResolver)
                .setPoolConcurrencyPolicy(PoolConcurrencyPolicy.LAX)
                .setOffLockDisposalEnabled(true)
                .setMaxConnTotal(properties.getHttpClient().getMaxConnectionsTotal())
                .setMaxConnPerRoute(properties.getHttpClient().getMaxConnectionsPerRoute())
                .setDefaultConnectionConfig(connectionConfig)
                .build();

        RequestConfig requestConfig = RequestConfig.custom()
                .setConnectionRequestTimeout(connectTimeout)
                .setResponseTimeout(requestTimeout)
                .setRedirectsEnabled(false)
                .setHardCancellationEnabled(true)
                .build();

        this.httpClient = HttpClients.custom()
                .setConnectionManager(connectionManager)
                .setDefaultRequestConfig(requestConfig)
                .disableRedirectHandling()
                .disableAutomaticRetries()
                .build();

        this.deadlineScheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "fairhook-http-deadline");
            t.setDaemon(true);
            return t;
        });
    }

    @Override
    public DeliveryTransportResult send(ClaimedDelivery delivery) {
        long startNanos = System.nanoTime();
        long timestampSeconds = Instant.now().getEpochSecond();
        String signature = WebhookSigner.sign(
                delivery.signingSecret(),
                delivery.deliveryId(),
                timestampSeconds,
                delivery.payload()
        );

        HttpPost post = new HttpPost(delivery.targetUrl());
        post.setHeader(WebhookSigner.HEADER_WEBHOOK_ID, delivery.deliveryId().toString());
        post.setHeader(WebhookSigner.HEADER_WEBHOOK_TIMESTAMP, Long.toString(timestampSeconds));
        post.setHeader(WebhookSigner.HEADER_WEBHOOK_SIGNATURE, signature);
        post.setHeader("User-Agent", "FairHook/1.0");

        ContentType contentType = ContentType.parse(delivery.contentType());
        post.setEntity(new ByteArrayEntity(delivery.payload(), contentType));

        long requestTimeoutMs = Math.max(100L, properties.getHttpClient().getRequestTimeout().toMillis());
        int maxResponseBytes = properties.getHttpClient().getMaxResponseBytes();

        AtomicBoolean deadlineExceeded = new AtomicBoolean(false);
        AtomicBoolean responseTooLarge = new AtomicBoolean(false);
        ScheduledFuture<?> deadlineTask = deadlineScheduler.schedule(() -> {
            deadlineExceeded.set(true);
            post.cancel();
        }, requestTimeoutMs, TimeUnit.MILLISECONDS);

        try {
            return httpClient.execute(post, response -> {
                int status = response.getCode();
                Header retryAfter = response.getFirstHeader("Retry-After");
                String retryAfterValue = retryAfter != null ? retryAfter.getValue() : null;

                BodyReadResult body = readBoundedBody(
                        response.getEntity(),
                        maxResponseBytes,
                        post,
                        deadlineExceeded,
                        responseTooLarge
                );
                long durationMs = elapsedMillis(startNanos);

                if (deadlineExceeded.get()) {
                    return new DeliveryTransportResult(
                            AttemptOutcome.TIMEOUT,
                            status,
                            null,
                            durationMs,
                            "Total call deadline of " + requestTimeoutMs + " ms exceeded",
                            body.snippet(),
                            true,
                            true
                    );
                }

                if (body.tooLarge() || responseTooLarge.get()) {
                    return new DeliveryTransportResult(
                            AttemptOutcome.RESPONSE_TOO_LARGE,
                            status,
                            null,
                            durationMs,
                            "Response body exceeded " + maxResponseBytes + " byte cap",
                            body.snippet(),
                            true,
                            true
                    );
                }

                return classifyHttpStatus(status, retryAfterValue, durationMs, body.snippet());
            });
        } catch (Exception ex) {
            long durationMs = elapsedMillis(startNanos);
            if (responseTooLarge.get()) {
                return new DeliveryTransportResult(
                        AttemptOutcome.RESPONSE_TOO_LARGE,
                        null,
                        null,
                        durationMs,
                        "Response body exceeded " + maxResponseBytes + " byte cap",
                        null,
                        true,
                        true
                );
            }
            return classifyException(ex, deadlineExceeded.get(), durationMs, requestTimeoutMs);
        } finally {
            deadlineTask.cancel(false);
        }
    }

    private DeliveryTransportResult classifyHttpStatus(
            int status,
            String retryAfterHeader,
            long durationMs,
            String snippet
    ) {
        if (status >= 200 && status < 300) {
            return new DeliveryTransportResult(
                    AttemptOutcome.DELIVERED,
                    status,
                    null,
                    durationMs,
                    null,
                    snippet,
                    false,
                    false
            );
        }
        if (status == 429) {
            return new DeliveryTransportResult(
                    AttemptOutcome.RATE_LIMITED,
                    status,
                    retryAfterHeader,
                    durationMs,
                    "HTTP 429 Too Many Requests",
                    snippet,
                    true,
                    false
            );
        }
        if (status >= 500) {
            return new DeliveryTransportResult(
                    AttemptOutcome.HTTP_ERROR,
                    status,
                    null,
                    durationMs,
                    "Target returned HTTP " + status,
                    snippet,
                    true,
                    true
            );
        }
        // Non-429 4xx and unfollowed 3xx redirects fail fast without retries.
        return new DeliveryTransportResult(
                AttemptOutcome.HTTP_ERROR,
                status,
                null,
                durationMs,
                "Non-retryable HTTP " + status,
                snippet,
                false,
                false
        );
    }

    private DeliveryTransportResult classifyException(
            Exception ex,
            boolean deadlineExceeded,
            long durationMs,
            long requestTimeoutMs
    ) {
        SsrfBlockedException ssrf = findCause(ex, SsrfBlockedException.class);
        if (ssrf != null) {
            return new DeliveryTransportResult(
                    AttemptOutcome.SSRF_BLOCKED,
                    null,
                    null,
                    durationMs,
                    ssrf.getMessage(),
                    null,
                    false,
                    false
            );
        }

        if (deadlineExceeded || hasCause(ex, SocketTimeoutException.class) || hasCause(ex, TimeoutException.class)) {
            return new DeliveryTransportResult(
                    AttemptOutcome.TIMEOUT,
                    null,
                    null,
                    durationMs,
                    deadlineExceeded
                            ? "Total call deadline of " + requestTimeoutMs + " ms exceeded"
                            : rootMessage(ex),
                    null,
                    true,
                    true
            );
        }

        return new DeliveryTransportResult(
                AttemptOutcome.CONNECTION_ERROR,
                null,
                null,
                durationMs,
                rootMessage(ex),
                null,
                true,
                true
        );
    }

    private record BodyReadResult(String snippet, boolean tooLarge) {
    }

    private static BodyReadResult readBoundedBody(
            HttpEntity entity,
            int maxResponseBytes,
            HttpPost post,
            AtomicBoolean deadlineExceeded,
            AtomicBoolean responseTooLarge
    ) throws IOException {
        if (entity == null) {
            return new BodyReadResult(null, false);
        }

        try (InputStream in = entity.getContent()) {
            if (in == null) {
                return new BodyReadResult(null, false);
            }
            byte[] buffer = new byte[4096];
            ByteArrayOutputStream snippetOut = new ByteArrayOutputStream(MAX_SNIPPET_BYTES);
            int totalRead = 0;
            int read;
            while (!deadlineExceeded.get() && (read = in.read(buffer)) != -1) {
                int remainingForSnippet = MAX_SNIPPET_BYTES - snippetOut.size();
                if (remainingForSnippet > 0) {
                    snippetOut.write(buffer, 0, Math.min(read, remainingForSnippet));
                }
                totalRead += read;
                if (totalRead > maxResponseBytes) {
                    responseTooLarge.set(true);
                    post.cancel();
                    return new BodyReadResult(toUtf8(snippetOut), true);
                }
            }
            return new BodyReadResult(toUtf8(snippetOut), false);
        }
    }

    private static String toUtf8(ByteArrayOutputStream out) {
        if (out.size() == 0) {
            return null;
        }
        return out.toString(StandardCharsets.UTF_8);
    }

    private static long elapsedMillis(long startNanos) {
        return Math.max(0L, (System.nanoTime() - startNanos) / 1_000_000L);
    }

    private static boolean hasCause(Throwable t, Class<? extends Throwable> target) {
        return findCause(t, target) != null;
    }

    private static <T extends Throwable> T findCause(Throwable t, Class<T> target) {
        Throwable cur = t;
        while (cur != null) {
            if (target.isInstance(cur)) {
                return target.cast(cur);
            }
            cur = cur.getCause();
        }
        return null;
    }

    private static String rootMessage(Throwable t) {
        Throwable cur = t;
        while (cur.getCause() != null) {
            cur = cur.getCause();
        }
        return cur.getMessage() != null ? cur.getMessage() : cur.getClass().getSimpleName();
    }

    @PreDestroy
    public void close() {
        deadlineScheduler.shutdownNow();
        try {
            httpClient.close();
        } catch (IOException ignored) {
        }
        connectionManager.close();
    }
}
