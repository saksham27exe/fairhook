package io.fairhook.service;

import io.fairhook.domain.EndpointRecord;
import io.fairhook.domain.EndpointStatus;
import io.fairhook.repository.EndpointRepository;
import io.fairhook.service.DomainExceptions.BadRequestException;
import io.fairhook.service.DomainExceptions.ResourceNotFoundException;
import org.springframework.stereotype.Service;

import java.net.URI;
import java.security.SecureRandom;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.UUID;

@Service
public class EndpointService {

    private static final SecureRandom SECURE_RANDOM = new SecureRandom();
    private static final HexFormat HEX = HexFormat.of();

    private final EndpointRepository endpointRepository;

    public EndpointService(EndpointRepository endpointRepository) {
        this.endpointRepository = endpointRepository;
    }

    public EndpointRecord create(
            String tenantId,
            String url,
            String signingSecret,
            Integer maxInFlight,
            Integer maxAttempts
    ) {
        validateWebhookUrl(url);
        String resolvedSecret = resolveSigningSecret(signingSecret);
        int resolvedMaxInFlight = maxInFlight != null ? maxInFlight : 10;
        int resolvedMaxAttempts = maxAttempts != null ? maxAttempts : 8;
        return endpointRepository.insert(
                UUID.randomUUID(),
                tenantId.trim(),
                url.trim(),
                resolvedSecret,
                resolvedMaxInFlight,
                resolvedMaxAttempts
        );
    }

    public EndpointRecord getById(UUID id) {
        return endpointRepository.findById(id)
                .orElseThrow(() -> new ResourceNotFoundException("Endpoint not found: " + id));
    }

    public List<EndpointRecord> list(String tenantId, int limit) {
        int clampedLimit = Math.clamp(limit, 1, 500);
        return endpointRepository.findAll(tenantId, clampedLimit);
    }

    public EndpointRecord update(
            UUID id,
            EndpointStatus status,
            Integer maxInFlight,
            Integer maxAttempts,
            boolean resetCircuit
    ) {
        return endpointRepository.updateConfig(id, status, maxInFlight, maxAttempts, resetCircuit)
                .orElseThrow(() -> new ResourceNotFoundException("Endpoint not found: " + id));
    }

    static void validateWebhookUrl(String rawUrl) {
        URI uri;
        try {
            uri = URI.create(rawUrl.trim());
        } catch (IllegalArgumentException ex) {
            throw new BadRequestException("Invalid endpoint URL: " + ex.getMessage());
        }

        String scheme = uri.getScheme();
        if (scheme == null) {
            throw new BadRequestException("Endpoint URL must include http or https scheme");
        }
        String normalizedScheme = scheme.toLowerCase(Locale.ROOT);
        if (!normalizedScheme.equals("http") && !normalizedScheme.equals("https")) {
            throw new BadRequestException("Endpoint URL scheme must be http or https");
        }
        if (uri.getHost() == null || uri.getHost().isBlank()) {
            throw new BadRequestException("Endpoint URL must include a valid host");
        }
        if (uri.getUserInfo() != null) {
            throw new BadRequestException("Endpoint URL must not contain userinfo credentials");
        }
    }

    private static String resolveSigningSecret(String provided) {
        if (provided == null || provided.isBlank()) {
            byte[] bytes = new byte[32];
            SECURE_RANDOM.nextBytes(bytes);
            return "whsec_" + HEX.formatHex(bytes);
        }
        String trimmed = provided.trim();
        if (trimmed.length() < 16) {
            throw new BadRequestException("signingSecret must be at least 16 characters when provided");
        }
        return trimmed;
    }
}
