package io.fairhook.security;

import com.sun.net.httpserver.HttpServer;
import io.fairhook.config.FairhookProperties;
import io.fairhook.delivery.ApacheWebhookHttpClient;
import io.fairhook.delivery.DeliveryTransportResult;
import io.fairhook.domain.AttemptOutcome;
import io.fairhook.domain.ClaimedDelivery;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Iterator;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SsrfDefenseTest {

    @Test
    void blocksPrivateLoopbackLinkLocalCgnatUlaAndEmbeddedIpv4Addresses() throws Exception {
        String[] blocked = {
                "127.0.0.1",
                "127.42.0.1",
                "169.254.169.254",
                "10.0.0.1",
                "172.16.0.1",
                "172.31.255.254",
                "192.168.1.50",
                "100.64.0.1",
                "100.100.100.200",
                "0.0.0.0",
                "224.0.0.1",
                "255.255.255.255",
                "::1",
                "::",
                "fe80::1",
                "fc00::1",
                "fd12:3456::1",
                "::ffff:127.0.0.1",
                "::ffff:169.254.169.254",
                "2002:7f00:0001::1",
                "2001:0000:4136:e378:8000:63bf:3fff:fdd2",
                "64:ff9b::169.254.169.254"
        };

        for (String ip : blocked) {
            InetAddress addr = InetAddress.getByName(ip);
            assertThat(IpAddressPolicy.isBlocked(addr))
                    .as("Expected %s to be blocked", ip)
                    .isTrue();
        }

        byte[][] rawBlockedIpv6 = {
                new byte[]{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, (byte) 0xff, (byte) 0xff, 127, 0, 0, 1},
                new byte[]{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, (byte) 169, (byte) 254, (byte) 169, (byte) 254}
        };
        for (byte[] raw : rawBlockedIpv6) {
            assertThat(IpAddressPolicy.isBlocked(InetAddress.getByAddress(raw))).isTrue();
        }
    }

    @Test
    void allowsLegitimatePublicAddresses() throws Exception {
        String[] allowed = {
                "93.184.216.34",
                "8.8.8.8",
                "1.1.1.1",
                "2606:2800:220:1:248:1893:25c8:1946"
        };

        for (String ip : allowed) {
            assertThat(IpAddressPolicy.isBlocked(InetAddress.getByName(ip)))
                    .as("Expected public IP %s to be allowed", ip)
                    .isFalse();
        }
    }

    @Test
    void failsClosedOnMixedPublicAndPrivateAnswersAndPinsSingleLookup() throws Exception {
        FairhookProperties props = new FairhookProperties();
        props.getSsrf().setBlockPrivateNetworks(true);

        PinningDnsResolver mixedResolver = new PinningDnsResolver(props, host -> new InetAddress[]{
                InetAddress.getByName("93.184.216.34"),
                InetAddress.getByName("169.254.169.254")
        });

        assertThatThrownBy(() -> mixedResolver.resolve("evil-dual.example"))
                .isInstanceOf(SsrfBlockedException.class);

        // Simulate DNS rebinding: lookup #1 returns loopback, lookup #2 would return public, or vice versa.
        // First verify a single lookup is performed per TCP connect and pinned without a second DNS call.
        HttpServer localServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        localServer.createContext("/hook", ex -> {
            ex.getRequestBody().readAllBytes();
            ex.sendResponseHeaders(200, -1);
            ex.close();
        });
        localServer.start();
        try {
            int port = localServer.getAddress().getPort();
            AtomicInteger lookups = new AtomicInteger();

            // First test with blocking enabled: lookup #1 returns private IP -> blocked immediately at connect layer
            PinningDnsResolver rebindBlockedResolver = new PinningDnsResolver(props, host -> {
                lookups.incrementAndGet();
                return new InetAddress[]{InetAddress.getByAddress(host, new byte[]{127, 0, 0, 1})};
            });

            ApacheWebhookHttpClient client = new ApacheWebhookHttpClient(
                    props,
                    singleProvider(rebindBlockedResolver)
            );
            try {
                DeliveryTransportResult blockedRes = client.send(sampleDelivery("http://rebind.attacker:" + port + "/hook"));
                assertThat(blockedRes.outcome()).isEqualTo(AttemptOutcome.SSRF_BLOCKED);
                assertThat(blockedRes.retryable()).isFalse();
                assertThat(lookups.get()).isEqualTo(1);
            } finally {
                client.close();
            }

            // Verify single-lookup pinning: even if hostLookup WOULD rebind on lookup #2 to 169.254.169.254,
            // HttpClient connects using lookup #1's pinned address without re-resolving!
            FairhookProperties allowProps = new FairhookProperties();
            allowProps.getSsrf().setBlockPrivateNetworks(false);
            AtomicInteger pinnedLookups = new AtomicInteger();
            PinningDnsResolver singleLookupResolver = new PinningDnsResolver(allowProps, host -> {
                if (pinnedLookups.incrementAndGet() == 1) {
                    return new InetAddress[]{InetAddress.getByAddress(host, new byte[]{127, 0, 0, 1})};
                }
                return new InetAddress[]{InetAddress.getByAddress(host, new byte[]{(byte) 169, (byte) 254, (byte) 169, (byte) 254})};
            });

            ApacheWebhookHttpClient pinnedClient = new ApacheWebhookHttpClient(
                    allowProps,
                    singleProvider(singleLookupResolver)
            );
            try {
                DeliveryTransportResult okRes = pinnedClient.send(sampleDelivery("http://rebind.attacker:" + port + "/hook"));
                assertThat(okRes.outcome()).isEqualTo(AttemptOutcome.DELIVERED);
                assertThat(pinnedLookups.get()).isEqualTo(1);
            } finally {
                pinnedClient.close();
            }
        } finally {
            localServer.stop(0);
        }
    }

    private static ClaimedDelivery sampleDelivery(String url) {
        return new ClaimedDelivery(
                UUID.randomUUID(),
                UUID.randomUUID(),
                "tenant_ssrf",
                url,
                "whsec_0123456789abcdef0123456789abcdef",
                5,
                5,
                "ssrf-key-" + UUID.randomUUID(),
                "test.ssrf",
                "{\"ok\":true}".getBytes(StandardCharsets.UTF_8),
                "application/json",
                0,
                1L,
                Instant.now().plusSeconds(30),
                false
        );
    }

    private static <T> ObjectProvider<T> singleProvider(T instance) {
        return new ObjectProvider<>() {
            @Override
            public T getObject() {
                return instance;
            }

            @Override
            public T getObject(Object... args) {
                return instance;
            }

            @Override
            public T getIfAvailable() {
                return instance;
            }

            @Override
            public T getIfUnique() {
                return instance;
            }

            @Override
            public Iterator<T> iterator() {
                return Stream.of(instance).iterator();
            }

            @Override
            public Stream<T> stream() {
                return Stream.of(instance);
            }
        };
    }
}
