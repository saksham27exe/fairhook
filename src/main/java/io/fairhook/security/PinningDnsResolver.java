package io.fairhook.security;

import io.fairhook.config.FairhookProperties;
import org.apache.hc.client5.http.DnsResolver;
import org.apache.hc.client5.http.SystemDefaultDnsResolver;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.net.InetAddress;
import java.net.UnknownHostException;

/**
 * Single-lookup {@link DnsResolver} that validates every resolved address against
 * {@link IpAddressPolicy} and returns those exact {@link InetAddress} instances for TCP connect,
 * eliminating TOCTOU DNS-rebinding attacks.
 */
@Component
public class PinningDnsResolver implements DnsResolver {

    @FunctionalInterface
    public interface HostLookup {
        InetAddress[] resolveAll(String host) throws UnknownHostException;
    }

    private final FairhookProperties properties;
    private final HostLookup hostLookup;

    @Autowired
    public PinningDnsResolver(FairhookProperties properties) {
        this(properties, SystemDefaultDnsResolver.INSTANCE::resolve);
    }

    PinningDnsResolver(FairhookProperties properties, HostLookup hostLookup) {
        this.properties = properties;
        this.hostLookup = hostLookup;
    }

    @Override
    public InetAddress[] resolve(String host) throws UnknownHostException {
        if (host == null || host.isBlank()) {
            throw new SsrfBlockedException("SSRF_BLOCKED: blank host");
        }
        InetAddress[] resolved = hostLookup.resolveAll(host);
        if (resolved == null || resolved.length == 0) {
            throw new UnknownHostException("No DNS addresses returned for host: " + host);
        }

        if (properties.getSsrf().isBlockPrivateNetworks()) {
            for (InetAddress address : resolved) {
                if (IpAddressPolicy.isBlocked(address)) {
                    throw new SsrfBlockedException(
                            "SSRF_BLOCKED: host '" + host + "' resolved to disallowed IP " + address.getHostAddress());
                }
            }
        }
        return resolved;
    }

    @Override
    public String resolveCanonicalHostname(String host) {
        return host;
    }
}
