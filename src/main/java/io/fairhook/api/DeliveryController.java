package io.fairhook.api;

import io.fairhook.domain.AttemptOutcome;
import io.fairhook.domain.DeliveryAttemptRecord;
import io.fairhook.domain.DeliveryRecord;
import io.fairhook.domain.DeliveryStatus;
import io.fairhook.service.DeliveryQueryService;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

@RestController
@RequestMapping("/deliveries")
public class DeliveryController {

    private final DeliveryQueryService queryService;

    public DeliveryController(DeliveryQueryService queryService) {
        this.queryService = queryService;
    }

    public record DeliveryAttemptResponse(
            long id,
            int attemptNumber,
            long fenceToken,
            String workerId,
            AttemptOutcome outcome,
            Integer httpStatus,
            long durationMs,
            String errorMessage,
            String responseSnippet,
            Instant attemptedAt
    ) {
        static DeliveryAttemptResponse from(DeliveryAttemptRecord a) {
            return new DeliveryAttemptResponse(
                    a.id(),
                    a.attemptNumber(),
                    a.fenceToken(),
                    a.workerId(),
                    a.outcome(),
                    a.httpStatus(),
                    a.durationMs(),
                    a.errorMessage(),
                    a.responseSnippet(),
                    a.attemptedAt()
            );
        }
    }

    public record DeliveryDetailsResponse(
            UUID id,
            UUID endpointId,
            String idempotencyKey,
            String eventType,
            String payloadPreview,
            int payloadBytes,
            DeliveryStatus status,
            int attemptCount,
            long fenceToken,
            String claimedBy,
            Instant nextAttemptAt,
            Instant leaseUntil,
            Integer lastHttpStatus,
            String lastErrorCode,
            Instant createdAt,
            Instant updatedAt,
            Instant completedAt,
            List<DeliveryAttemptResponse> attempts
    ) {
        static DeliveryDetailsResponse from(DeliveryQueryService.DeliveryDetails details) {
            DeliveryRecord d = details.delivery();
            return new DeliveryDetailsResponse(
                    d.id(),
                    d.endpointId(),
                    d.idempotencyKey(),
                    d.eventType(),
                    previewPayload(d.payload()),
                    d.payload().length,
                    d.status(),
                    d.attemptCount(),
                    d.fenceToken(),
                    d.claimedBy(),
                    d.nextAttemptAt(),
                    d.leaseUntil(),
                    d.lastHttpStatus(),
                    d.lastErrorCode(),
                    d.createdAt(),
                    d.updatedAt(),
                    d.completedAt(),
                    details.attempts().stream().map(DeliveryAttemptResponse::from).toList()
            );
        }
    }

    public record DeliverySummaryResponse(
            UUID id,
            UUID endpointId,
            String idempotencyKey,
            String eventType,
            DeliveryStatus status,
            int attemptCount,
            long fenceToken,
            Instant nextAttemptAt,
            Instant leaseUntil,
            Integer lastHttpStatus,
            String lastErrorCode,
            Instant createdAt,
            Instant completedAt
    ) {
        static DeliverySummaryResponse from(DeliveryRecord d) {
            return new DeliverySummaryResponse(
                    d.id(),
                    d.endpointId(),
                    d.idempotencyKey(),
                    d.eventType(),
                    d.status(),
                    d.attemptCount(),
                    d.fenceToken(),
                    d.nextAttemptAt(),
                    d.leaseUntil(),
                    d.lastHttpStatus(),
                    d.lastErrorCode(),
                    d.createdAt(),
                    d.completedAt()
            );
        }
    }

    @GetMapping("/{id}")
    public DeliveryDetailsResponse getById(@PathVariable UUID id) {
        return DeliveryDetailsResponse.from(queryService.getDetails(id));
    }

    @GetMapping
    public List<DeliverySummaryResponse> list(
            @RequestParam(required = false) UUID endpointId,
            @RequestParam(required = false) DeliveryStatus status,
            @RequestParam(defaultValue = "100") int limit
    ) {
        return queryService.list(endpointId, status, limit).stream()
                .map(DeliverySummaryResponse::from)
                .toList();
    }

    private static String previewPayload(byte[] payload) {
        if (payload == null) {
            return "";
        }
        int len = Math.min(payload.length, 512);
        String preview = new String(payload, 0, len, StandardCharsets.UTF_8);
        return payload.length > len ? preview + "..." : preview;
    }
}
