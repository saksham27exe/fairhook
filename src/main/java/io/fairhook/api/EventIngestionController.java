package io.fairhook.api;

import io.fairhook.config.FairhookProperties;
import io.fairhook.domain.DeliveryRecord;
import io.fairhook.domain.DeliveryStatus;
import io.fairhook.service.DomainExceptions.BadRequestException;
import io.fairhook.service.DomainExceptions.PayloadTooLargeException;
import io.fairhook.service.EventIngestionService;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.time.Instant;
import java.util.UUID;

@RestController
@RequestMapping("/events")
public class EventIngestionController {

    private static final int ENVELOPE_OVERHEAD_BYTES = 16_384;

    private final FairhookProperties properties;
    private final RawEventRequestParser parser;
    private final EventIngestionService ingestionService;

    public EventIngestionController(
            FairhookProperties properties,
            RawEventRequestParser parser,
            EventIngestionService ingestionService
    ) {
        this.properties = properties;
        this.parser = parser;
        this.ingestionService = ingestionService;
    }

    public record IngestEventResponse(
            UUID deliveryId,
            UUID endpointId,
            String idempotencyKey,
            DeliveryStatus status,
            boolean deduplicated,
            Instant createdAt
    ) {
    }

    @PostMapping(consumes = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<IngestEventResponse> ingest(HttpServletRequest request) {
        int maxPayloadBytes = properties.getIngestion().getMaxPayloadBytes();
        int maxEnvelopeBytes = maxPayloadBytes + ENVELOPE_OVERHEAD_BYTES;

        byte[] rawBody = readBounded(request, maxEnvelopeBytes);
        RawEventRequestParser.ParsedEvent parsed = parser.parse(rawBody, maxPayloadBytes);

        EventIngestionService.IngestResult result = ingestionService.ingest(
                parsed.endpointId(),
                parsed.idempotencyKey(),
                parsed.eventType(),
                parsed.rawPayloadBytes(),
                MediaType.APPLICATION_JSON_VALUE
        );

        DeliveryRecord d = result.delivery();
        return ResponseEntity.accepted().body(new IngestEventResponse(
                d.id(),
                d.endpointId(),
                d.idempotencyKey(),
                d.status(),
                result.deduplicated(),
                d.createdAt()
        ));
    }

    private static byte[] readBounded(HttpServletRequest request, int maxBytes) {
        long contentLength = request.getContentLengthLong();
        if (contentLength > maxBytes) {
            throw new PayloadTooLargeException("Request body exceeds maximum allowed size");
        }

        try (InputStream in = request.getInputStream()) {
            ByteArrayOutputStream out = new ByteArrayOutputStream(
                    contentLength > 0 ? (int) Math.min(contentLength, maxBytes) : 4096);
            byte[] buffer = new byte[8192];
            int total = 0;
            int read;
            while ((read = in.read(buffer)) != -1) {
                total += read;
                if (total > maxBytes) {
                    throw new PayloadTooLargeException("Request body exceeds maximum allowed size");
                }
                out.write(buffer, 0, read);
            }
            return out.toByteArray();
        } catch (IOException ex) {
            throw new BadRequestException("Failed to read request body");
        }
    }
}
