package io.fairhook.service;

import io.fairhook.delivery.FairClaimer;
import io.fairhook.domain.DeliveryRecord;
import io.fairhook.domain.EndpointRecord;
import io.fairhook.domain.EndpointStatus;
import io.fairhook.metrics.FairhookMetrics;
import io.fairhook.repository.DeliveryRepository;
import io.fairhook.repository.EndpointRepository;
import io.fairhook.service.DomainExceptions.ConflictException;
import io.fairhook.service.DomainExceptions.ResourceNotFoundException;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Service;

import java.util.UUID;

@Service
public class EventIngestionService {

    private final EndpointRepository endpointRepository;
    private final DeliveryRepository deliveryRepository;
    private final ObjectProvider<FairClaimer> fairClaimerProvider;
    private final FairhookMetrics metrics;

    public EventIngestionService(
            EndpointRepository endpointRepository,
            DeliveryRepository deliveryRepository,
            ObjectProvider<FairClaimer> fairClaimerProvider,
            FairhookMetrics metrics
    ) {
        this.endpointRepository = endpointRepository;
        this.deliveryRepository = deliveryRepository;
        this.fairClaimerProvider = fairClaimerProvider;
        this.metrics = metrics;
    }

    public record IngestResult(DeliveryRecord delivery, boolean deduplicated) {
    }

    public IngestResult ingest(
            UUID endpointId,
            String idempotencyKey,
            String eventType,
            byte[] payload,
            String contentType
    ) {
        EndpointRecord endpoint = endpointRepository.findById(endpointId)
                .orElseThrow(() -> new ResourceNotFoundException("Endpoint not found: " + endpointId));

        if (endpoint.status() != EndpointStatus.ACTIVE) {
            throw new ConflictException("Endpoint is disabled: " + endpointId);
        }

        DeliveryRepository.InsertOutcome outcome = deliveryRepository.insertIdempotent(
                UUID.randomUUID(),
                endpointId,
                idempotencyKey,
                eventType,
                payload,
                contentType
        );
        metrics.recordIngested(!outcome.created());
        if (outcome.created()) {
            fairClaimerProvider.ifAvailable(FairClaimer::wakeUp);
        }
        return new IngestResult(outcome.delivery(), !outcome.created());
    }
}
