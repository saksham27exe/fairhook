package io.fairhook.service;

import io.fairhook.domain.DeliveryAttemptRecord;
import io.fairhook.domain.DeliveryRecord;
import io.fairhook.domain.DeliveryStatus;
import io.fairhook.repository.DeliveryAttemptRepository;
import io.fairhook.repository.DeliveryRepository;
import io.fairhook.service.DomainExceptions.ResourceNotFoundException;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.UUID;

@Service
public class DeliveryQueryService {

    private final DeliveryRepository deliveryRepository;
    private final DeliveryAttemptRepository attemptRepository;

    public DeliveryQueryService(
            DeliveryRepository deliveryRepository,
            DeliveryAttemptRepository attemptRepository
    ) {
        this.deliveryRepository = deliveryRepository;
        this.attemptRepository = attemptRepository;
    }

    public record DeliveryDetails(DeliveryRecord delivery, List<DeliveryAttemptRecord> attempts) {
    }

    public DeliveryDetails getDetails(UUID deliveryId) {
        DeliveryRecord delivery = deliveryRepository.findById(deliveryId)
                .orElseThrow(() -> new ResourceNotFoundException("Delivery not found: " + deliveryId));
        List<DeliveryAttemptRecord> attempts = attemptRepository.findByDeliveryId(deliveryId);
        return new DeliveryDetails(delivery, attempts);
    }

    public List<DeliveryRecord> list(UUID endpointId, DeliveryStatus status, int limit) {
        int clampedLimit = Math.clamp(limit, 1, 500);
        return deliveryRepository.findByFilter(endpointId, status, clampedLimit);
    }
}
