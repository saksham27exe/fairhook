package io.fairhook.mock;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Configurable local mock customer webhook receiver supporting {@code ok}, {@code slow},
 * {@code tarpit}, {@code slowloris}, {@code oversized}, {@code 500}, {@code 429}, and {@code 400}
 * behavior per tenant route without Docker or external services.
 */
public final class MockWebhookServer implements AutoCloseable {

    public enum Mode {
        OK,
        SLOW,
        TARPIT,
        SLOW_LORIS,
        OVERSIZED,
        HTTP_500,
        HTTP_429,
        HTTP_400
    }

    public record TenantBehavior(Mode mode, long delayMs, int retryAfterSeconds) {
        public static TenantBehavior ok() {
            return new TenantBehavior(Mode.OK, 0, 1);
        }
    }

    public static final class TenantStats {
        private final AtomicLong totalRequests = new AtomicLong();
        private final AtomicLong completedResponses = new AtomicLong();
        private final AtomicInteger activeRequests = new AtomicInteger();
        private final AtomicInteger maxConcurrentObserved = new AtomicInteger();

        public long totalRequests() {
            return totalRequests.get();
        }

        public long completedResponses() {
            return completedResponses.get();
        }

        public int maxConcurrentObserved() {
            return maxConcurrentObserved.get();
        }
    }

    private final HttpServer server;
    private final ExecutorService executor;
    private final Map<String, TenantBehavior> behaviors = new ConcurrentHashMap<>();
    private final Map<String, TenantStats> stats = new ConcurrentHashMap<>();

    public MockWebhookServer(int port) throws IOException {
        this.server = HttpServer.create(new InetSocketAddress("127.0.0.1", port), 1024);
        this.executor = Executors.newVirtualThreadPerTaskExecutor();
        this.server.setExecutor(this.executor);
        this.server.createContext("/t/", this::handleTenantWebhook);
        this.server.createContext("/admin/mode", this::handleAdminMode);
        this.server.createContext("/admin/stats", this::handleAdminStats);
    }

    public void start() {
        server.start();
    }

    public int port() {
        return server.getAddress().getPort();
    }

    public String urlForTenant(String tenantKey) {
        return "http://127.0.0.1:" + port() + "/t/" + tenantKey;
    }

    public void setBehavior(String tenantKey, TenantBehavior behavior) {
        behaviors.put(tenantKey, behavior);
    }

    public TenantStats statsFor(String tenantKey) {
        return stats.computeIfAbsent(tenantKey, ignored -> new TenantStats());
    }

    private void handleTenantWebhook(HttpExchange exchange) throws IOException {
        String path = exchange.getRequestURI().getPath();
        String tenantKey = path.length() > 3 ? path.substring(3) : "default";
        TenantStats tenantStats = statsFor(tenantKey);
        tenantStats.totalRequests.incrementAndGet();
        int current = tenantStats.activeRequests.incrementAndGet();
        tenantStats.maxConcurrentObserved.accumulateAndGet(current, Math::max);

        try {
            exchange.getRequestBody().readAllBytes();
            TenantBehavior behavior = behaviors.getOrDefault(tenantKey, TenantBehavior.ok());
            switch (behavior.mode()) {
                case OK -> sendEmpty(exchange, 200);
                case SLOW -> {
                    sleepQuietly(behavior.delayMs());
                    sendEmpty(exchange, 200);
                }
                case TARPIT -> {
                    sleepQuietly(behavior.delayMs() > 0 ? behavior.delayMs() : 10_000L);
                    sendEmpty(exchange, 200);
                }
                case SLOW_LORIS -> {
                    exchange.sendResponseHeaders(200, 0);
                    try (OutputStream out = exchange.getResponseBody()) {
                        for (int i = 0; i < 60; i++) {
                            out.write('x');
                            out.flush();
                            sleepQuietly(250);
                        }
                    } catch (IOException ignored) {
                    }
                }
                case OVERSIZED -> {
                    byte[] chunk = new byte[16_384];
                    Arrays.fill(chunk, (byte) 'Z');
                    exchange.sendResponseHeaders(200, chunk.length * 32L);
                    try (OutputStream out = exchange.getResponseBody()) {
                        for (int i = 0; i < 32; i++) {
                            out.write(chunk);
                        }
                    } catch (IOException ignored) {
                    }
                }
                case HTTP_500 -> sendText(exchange, 500, "simulated upstream 500");
                case HTTP_429 -> {
                    exchange.getResponseHeaders().add("Retry-After",
                            Integer.toString(Math.max(1, behavior.retryAfterSeconds())));
                    sendText(exchange, 429, "rate limited");
                }
                case HTTP_400 -> sendText(exchange, 400, "bad webhook payload");
            }
            tenantStats.completedResponses.incrementAndGet();
        } finally {
            tenantStats.activeRequests.decrementAndGet();
            exchange.close();
        }
    }

    private void handleAdminMode(HttpExchange exchange) throws IOException {
        URI uri = exchange.getRequestURI();
        Map<String, String> query = parseQuery(uri.getRawQuery());
        String tenant = query.getOrDefault("tenant", "default");
        Mode mode = Mode.valueOf(query.getOrDefault("mode", "OK").toUpperCase());
        long delayMs = Long.parseLong(query.getOrDefault("delayMs", "0"));
        int retryAfter = Integer.parseInt(query.getOrDefault("retryAfter", "1"));
        setBehavior(tenant, new TenantBehavior(mode, delayMs, retryAfter));
        sendText(exchange, 200, "updated " + tenant + " -> " + mode);
        exchange.close();
    }

    private void handleAdminStats(HttpExchange exchange) throws IOException {
        var sb = new StringBuilder("{");
        boolean first = true;
        for (var entry : stats.entrySet()) {
            if (!first) {
                sb.append(',');
            }
            first = false;
            TenantStats s = entry.getValue();
            sb.append('"').append(entry.getKey()).append("\":{")
                    .append("\"totalRequests\":").append(s.totalRequests())
                    .append(",\"completedResponses\":").append(s.completedResponses())
                    .append(",\"maxConcurrentObserved\":").append(s.maxConcurrentObserved())
                    .append('}');
        }
        sb.append('}');
        sendText(exchange, 200, sb.toString());
        exchange.close();
    }

    private static void sendEmpty(HttpExchange exchange, int status) throws IOException {
        exchange.sendResponseHeaders(status, -1);
    }

    private static void sendText(HttpExchange exchange, int status, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.sendResponseHeaders(status, bytes.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(bytes);
        }
    }

    private static void sleepQuietly(long ms) {
        if (ms <= 0) {
            return;
        }
        try {
            Thread.sleep(ms);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        }
    }

    private static Map<String, String> parseQuery(String rawQuery) {
        Map<String, String> result = new ConcurrentHashMap<>();
        if (rawQuery == null || rawQuery.isBlank()) {
            return result;
        }
        for (String pair : rawQuery.split("&")) {
            int eq = pair.indexOf('=');
            if (eq > 0 && eq < pair.length() - 1) {
                result.put(pair.substring(0, eq), pair.substring(eq + 1));
            }
        }
        return result;
    }

    @Override
    public void close() {
        server.stop(0);
        executor.shutdownNow();
    }

    public static void main(String[] args) throws Exception {
        int port = 9090;
        for (String arg : args) {
            if (arg.startsWith("--port=")) {
                port = Integer.parseInt(arg.substring("--port=".length()));
            }
        }
        MockWebhookServer mock = new MockWebhookServer(port);
        mock.start();
        System.out.println("MockWebhookServer listening on http://127.0.0.1:" + mock.port());
        Thread.currentThread().join();
    }
}
