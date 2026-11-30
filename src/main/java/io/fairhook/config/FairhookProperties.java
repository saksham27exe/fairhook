package io.fairhook.config;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

import java.time.Duration;
import java.util.UUID;

@Validated
@ConfigurationProperties(prefix = "fairhook")
public class FairhookProperties {

    @NotBlank
    private String workerId = "worker-" + UUID.randomUUID();

    @Valid
    @NotNull
    private Ingestion ingestion = new Ingestion();

    @Valid
    @NotNull
    private Claimer claimer = new Claimer();

    @Valid
    @NotNull
    private Dispatcher dispatcher = new Dispatcher();

    @Valid
    @NotNull
    private Reaper reaper = new Reaper();

    @Valid
    @NotNull
    private Retry retry = new Retry();

    @Valid
    @NotNull
    private CircuitBreaker circuitBreaker = new CircuitBreaker();

    @Valid
    @NotNull
    private HttpClient httpClient = new HttpClient();

    @Valid
    @NotNull
    private Ssrf ssrf = new Ssrf();

    public String getWorkerId() {
        return workerId;
    }

    public void setWorkerId(String workerId) {
        this.workerId = workerId;
    }

    public Ingestion getIngestion() {
        return ingestion;
    }

    public void setIngestion(Ingestion ingestion) {
        this.ingestion = ingestion;
    }

    public Claimer getClaimer() {
        return claimer;
    }

    public void setClaimer(Claimer claimer) {
        this.claimer = claimer;
    }

    public Dispatcher getDispatcher() {
        return dispatcher;
    }

    public void setDispatcher(Dispatcher dispatcher) {
        this.dispatcher = dispatcher;
    }

    public Reaper getReaper() {
        return reaper;
    }

    public void setReaper(Reaper reaper) {
        this.reaper = reaper;
    }

    public Retry getRetry() {
        return retry;
    }

    public void setRetry(Retry retry) {
        this.retry = retry;
    }

    public CircuitBreaker getCircuitBreaker() {
        return circuitBreaker;
    }

    public void setCircuitBreaker(CircuitBreaker circuitBreaker) {
        this.circuitBreaker = circuitBreaker;
    }

    public HttpClient getHttpClient() {
        return httpClient;
    }

    public void setHttpClient(HttpClient httpClient) {
        this.httpClient = httpClient;
    }

    public Ssrf getSsrf() {
        return ssrf;
    }

    public void setSsrf(Ssrf ssrf) {
        this.ssrf = ssrf;
    }

    public static class Ingestion {
        @Min(1024)
        @Max(10_485_760)
        private int maxPayloadBytes = 262_144;

        public int getMaxPayloadBytes() {
            return maxPayloadBytes;
        }

        public void setMaxPayloadBytes(int maxPayloadBytes) {
            this.maxPayloadBytes = maxPayloadBytes;
        }
    }

    public static class Claimer {
        private boolean enabled = true;

        @NotNull
        private Duration pollInterval = Duration.ofMillis(50);

        @Min(1)
        @Max(1000)
        private int batchSize = 50;

        @Min(1)
        @Max(200)
        private int perEndpointCap = 5;

        @NotNull
        private Duration leaseDuration = Duration.ofSeconds(30);

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public Duration getPollInterval() {
            return pollInterval;
        }

        public void setPollInterval(Duration pollInterval) {
            this.pollInterval = pollInterval;
        }

        public int getBatchSize() {
            return batchSize;
        }

        public void setBatchSize(int batchSize) {
            this.batchSize = batchSize;
        }

        public int getPerEndpointCap() {
            return perEndpointCap;
        }

        public void setPerEndpointCap(int perEndpointCap) {
            this.perEndpointCap = perEndpointCap;
        }

        public Duration getLeaseDuration() {
            return leaseDuration;
        }

        public void setLeaseDuration(Duration leaseDuration) {
            this.leaseDuration = leaseDuration;
        }
    }

    public static class Dispatcher {
        @Min(1)
        @Max(10000)
        private int maxInFlight = 200;

        public int getMaxInFlight() {
            return maxInFlight;
        }

        public void setMaxInFlight(int maxInFlight) {
            this.maxInFlight = maxInFlight;
        }
    }

    public static class Reaper {
        private boolean enabled = true;

        @NotNull
        private Duration interval = Duration.ofSeconds(5);

        @Min(1)
        @Max(1000)
        private int batchSize = 100;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public Duration getInterval() {
            return interval;
        }

        public void setInterval(Duration interval) {
            this.interval = interval;
        }

        public int getBatchSize() {
            return batchSize;
        }

        public void setBatchSize(int batchSize) {
            this.batchSize = batchSize;
        }
    }

    public static class Retry {
        @NotNull
        private Duration baseDelay = Duration.ofMillis(500);

        @NotNull
        private Duration maxDelay = Duration.ofSeconds(60);

        @NotNull
        private Duration maxRetryAfter = Duration.ofSeconds(300);

        public Duration getBaseDelay() {
            return baseDelay;
        }

        public void setBaseDelay(Duration baseDelay) {
            this.baseDelay = baseDelay;
        }

        public Duration getMaxDelay() {
            return maxDelay;
        }

        public void setMaxDelay(Duration maxDelay) {
            this.maxDelay = maxDelay;
        }

        public Duration getMaxRetryAfter() {
            return maxRetryAfter;
        }

        public void setMaxRetryAfter(Duration maxRetryAfter) {
            this.maxRetryAfter = maxRetryAfter;
        }
    }

    public static class CircuitBreaker {
        @Min(1)
        @Max(1000)
        private int failureThreshold = 5;

        @NotNull
        private Duration openDuration = Duration.ofSeconds(30);

        @NotNull
        private Duration halfOpenProbeLease = Duration.ofSeconds(30);

        public int getFailureThreshold() {
            return failureThreshold;
        }

        public void setFailureThreshold(int failureThreshold) {
            this.failureThreshold = failureThreshold;
        }

        public Duration getOpenDuration() {
            return openDuration;
        }

        public void setOpenDuration(Duration openDuration) {
            this.openDuration = openDuration;
        }

        public Duration getHalfOpenProbeLease() {
            return halfOpenProbeLease;
        }

        public void setHalfOpenProbeLease(Duration halfOpenProbeLease) {
            this.halfOpenProbeLease = halfOpenProbeLease;
        }
    }

    public static class HttpClient {
        @NotNull
        private Duration connectTimeout = Duration.ofSeconds(2);

        @NotNull
        private Duration requestTimeout = Duration.ofSeconds(5);

        @Min(1024)
        @Max(10_485_760)
        private int maxResponseBytes = 65_536;

        @Min(1)
        @Max(4096)
        private int maxConnectionsTotal = 256;

        @Min(1)
        @Max(512)
        private int maxConnectionsPerRoute = 64;

        public Duration getConnectTimeout() {
            return connectTimeout;
        }

        public void setConnectTimeout(Duration connectTimeout) {
            this.connectTimeout = connectTimeout;
        }

        public Duration getRequestTimeout() {
            return requestTimeout;
        }

        public void setRequestTimeout(Duration requestTimeout) {
            this.requestTimeout = requestTimeout;
        }

        public int getMaxResponseBytes() {
            return maxResponseBytes;
        }

        public void setMaxResponseBytes(int maxResponseBytes) {
            this.maxResponseBytes = maxResponseBytes;
        }

        public int getMaxConnectionsTotal() {
            return maxConnectionsTotal;
        }

        public void setMaxConnectionsTotal(int maxConnectionsTotal) {
            this.maxConnectionsTotal = maxConnectionsTotal;
        }

        public int getMaxConnectionsPerRoute() {
            return maxConnectionsPerRoute;
        }

        public void setMaxConnectionsPerRoute(int maxConnectionsPerRoute) {
            this.maxConnectionsPerRoute = maxConnectionsPerRoute;
        }
    }

    public static class Ssrf {
        private boolean blockPrivateNetworks = true;

        public boolean isBlockPrivateNetworks() {
            return blockPrivateNetworks;
        }

        public void setBlockPrivateNetworks(boolean blockPrivateNetworks) {
            this.blockPrivateNetworks = blockPrivateNetworks;
        }
    }
}
