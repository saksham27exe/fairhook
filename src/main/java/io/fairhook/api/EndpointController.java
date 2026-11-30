package io.fairhook.api;

import io.fairhook.domain.CircuitState;
import io.fairhook.domain.EndpointRecord;
import io.fairhook.domain.EndpointStatus;
import io.fairhook.service.EndpointService;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

@RestController
@RequestMapping("/endpoints")
public class EndpointController {

    private final EndpointService endpointService;

    public EndpointController(EndpointService endpointService) {
        this.endpointService = endpointService;
    }

    public record CreateEndpointRequest(
            @NotBlank @Size(max = 128) String tenantId,
            @NotBlank @Size(max = 2048) String url,
            @Size(max = 255) String signingSecret,
            @Min(1) @Max(500) Integer maxInFlight,
            @Min(1) @Max(50) Integer maxAttempts
    ) {
    }

    public record UpdateEndpointRequest(
            EndpointStatus status,
            @Min(1) @Max(500) Integer maxInFlight,
            @Min(1) @Max(50) Integer maxAttempts,
            Boolean resetCircuit
    ) {
    }

    public record EndpointCreatedResponse(
            UUID id,
            String tenantId,
            String url,
            String signingSecret,
            EndpointStatus status,
            int maxInFlight,
            int maxAttempts,
            CircuitState circuitState,
            Instant createdAt
    ) {
    }

    public record EndpointResponse(
            UUID id,
            String tenantId,
            String url,
            String signingSecretHint,
            EndpointStatus status,
            int maxInFlight,
            int maxAttempts,
            CircuitState circuitState,
            int consecutiveFailures,
            Instant cooldownUntil,
            Instant halfOpenProbeUntil,
            Instant createdAt,
            Instant updatedAt
    ) {
        static EndpointResponse from(EndpointRecord r) {
            return new EndpointResponse(
                    r.id(),
                    r.tenantId(),
                    r.url(),
                    maskSecret(r.signingSecret()),
                    r.status(),
                    r.maxInFlight(),
                    r.maxAttempts(),
                    r.circuitState(),
                    r.consecutiveFailures(),
                    r.cooldownUntil(),
                    r.halfOpenProbeUntil(),
                    r.createdAt(),
                    r.updatedAt()
            );
        }

        private static String maskSecret(String secret) {
            if (secret == null || secret.length() <= 6) {
                return "****";
            }
            return "****" + secret.substring(secret.length() - 4);
        }
    }

    @PostMapping
    public ResponseEntity<EndpointCreatedResponse> create(@Valid @RequestBody CreateEndpointRequest request) {
        EndpointRecord created = endpointService.create(
                request.tenantId(),
                request.url(),
                request.signingSecret(),
                request.maxInFlight(),
                request.maxAttempts()
        );
        return ResponseEntity.status(HttpStatus.CREATED).body(new EndpointCreatedResponse(
                created.id(),
                created.tenantId(),
                created.url(),
                created.signingSecret(),
                created.status(),
                created.maxInFlight(),
                created.maxAttempts(),
                created.circuitState(),
                created.createdAt()
        ));
    }

    @GetMapping("/{id}")
    public EndpointResponse getById(@PathVariable UUID id) {
        return EndpointResponse.from(endpointService.getById(id));
    }

    @GetMapping
    public List<EndpointResponse> list(
            @RequestParam(required = false) String tenantId,
            @RequestParam(defaultValue = "100") int limit
    ) {
        return endpointService.list(tenantId, limit).stream()
                .map(EndpointResponse::from)
                .toList();
    }

    @PatchMapping("/{id}")
    public EndpointResponse update(
            @PathVariable UUID id,
            @Valid @RequestBody UpdateEndpointRequest request
    ) {
        EndpointRecord updated = endpointService.update(
                id,
                request.status(),
                request.maxInFlight(),
                request.maxAttempts(),
                Boolean.TRUE.equals(request.resetCircuit())
        );
        return EndpointResponse.from(updated);
    }
}
