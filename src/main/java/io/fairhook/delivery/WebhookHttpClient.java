package io.fairhook.delivery;

import io.fairhook.domain.ClaimedDelivery;

public interface WebhookHttpClient {

    DeliveryTransportResult send(ClaimedDelivery delivery);
}
