package io.fairhook.security;

import java.net.Inet4Address;
import java.net.Inet6Address;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.Arrays;

/**
 * Validates resolved IPv4/IPv6 addresses against private, loopback, link-local (cloud metadata),
 * CGNAT, multicast, ULA, and reserved address ranges.
 */
public final class IpAddressPolicy {

    private IpAddressPolicy() {
    }

    public static boolean isBlocked(InetAddress address) {
        if (address == null) {
            return true;
        }
        if (address.isAnyLocalAddress()
                || address.isLoopbackAddress()
                || address.isLinkLocalAddress()
                || address.isSiteLocalAddress()
                || address.isMulticastAddress()) {
            return true;
        }
        if (address instanceof Inet4Address ipv4) {
            return isBlockedIpv4(ipv4.getAddress());
        }
        if (address instanceof Inet6Address ipv6) {
            return isBlockedIpv6(ipv6.getAddress());
        }
        return true;
    }

    private static boolean isBlockedIpv4(byte[] bytes) {
        if (bytes.length != 4) {
            return true;
        }
        int b0 = Byte.toUnsignedInt(bytes[0]);
        int b1 = Byte.toUnsignedInt(bytes[1]);
        int b2 = Byte.toUnsignedInt(bytes[2]);

        // 0.0.0.0/8 ("this network")
        if (b0 == 0) {
            return true;
        }
        // 10.0.0.0/8 (RFC1918)
        if (b0 == 10) {
            return true;
        }
        // 100.64.0.0/10 (CGNAT / shared address space, incl. Alibaba metadata 100.100.100.200)
        if (b0 == 100 && (b1 & 0xC0) == 64) {
            return true;
        }
        // 127.0.0.0/8 (loopback)
        if (b0 == 127) {
            return true;
        }
        // 169.254.0.0/16 (link-local / cloud metadata 169.254.169.254)
        if (b0 == 169 && b1 == 254) {
            return true;
        }
        // 172.16.0.0/12 (RFC1918)
        if (b0 == 172 && (b1 >= 16 && b1 <= 31)) {
            return true;
        }
        // 192.0.0.0/24 (IETF protocol assignments) and 192.0.2.0/24 (TEST-NET-1)
        if (b0 == 192 && b1 == 0 && (b2 == 0 || b2 == 2)) {
            return true;
        }
        // 192.168.0.0/16 (RFC1918)
        if (b0 == 192 && b1 == 168) {
            return true;
        }
        // 198.18.0.0/15 (benchmarking)
        if (b0 == 198 && (b1 == 18 || b1 == 19)) {
            return true;
        }
        // 198.51.100.0/24 (TEST-NET-2)
        if (b0 == 198 && b1 == 51 && b2 == 100) {
            return true;
        }
        // 203.0.113.0/24 (TEST-NET-3)
        if (b0 == 203 && b1 == 0 && b2 == 113) {
            return true;
        }
        // 224.0.0.0/4 (multicast) and 240.0.0.0/4 (reserved / broadcast)
        return b0 >= 224;
    }

    private static boolean isBlockedIpv6(byte[] bytes) {
        if (bytes.length != 16) {
            return true;
        }
        int b0 = Byte.toUnsignedInt(bytes[0]);
        int b1 = Byte.toUnsignedInt(bytes[1]);
        int b2 = Byte.toUnsignedInt(bytes[2]);
        int b3 = Byte.toUnsignedInt(bytes[3]);

        // Unspecified (::) and loopback (::1)
        boolean allZeroFirst15 = true;
        for (int i = 0; i < 15; i++) {
            if (bytes[i] != 0) {
                allZeroFirst15 = false;
                break;
            }
        }
        if (allZeroFirst15 && (bytes[15] == 0 || bytes[15] == 1)) {
            return true;
        }

        // IPv6 Unique Local Addresses (fc00::/7)
        if ((b0 & 0xFE) == 0xFC) {
            return true;
        }
        // Link-local (fe80::/10)
        if (b0 == 0xFE && (b1 & 0xC0) == 0x80) {
            return true;
        }
        // Multicast (ff00::/8)
        if (b0 == 0xFF) {
            return true;
        }
        // Documentation 2001:db8::/32
        if (b0 == 0x20 && b1 == 0x01 && b2 == 0x0D && b3 == 0xB8) {
            return true;
        }
        // 6to4 (2002::/16) and Teredo (2001::/32) tunneling can encapsulate private IPv4
        if (b0 == 0x20 && b1 == 0x02) {
            return true;
        }
        if (b0 == 0x20 && b1 == 0x01 && b2 == 0x00 && b3 == 0x00) {
            return true;
        }

        // IPv4-mapped (::ffff:0:0/96) and IPv4-compatible (::0:0/96)
        boolean prefixZero80 = true;
        for (int i = 0; i < 10; i++) {
            if (bytes[i] != 0) {
                prefixZero80 = false;
                break;
            }
        }
        if (prefixZero80) {
            int p10 = Byte.toUnsignedInt(bytes[10]);
            int p11 = Byte.toUnsignedInt(bytes[11]);
            if ((p10 == 0xFF && p11 == 0xFF) || (p10 == 0x00 && p11 == 0x00)) {
                return isBlockedIpv4(Arrays.copyOfRange(bytes, 12, 16));
            }
        }

        // NAT64 well-known prefix 64:ff9b::/96 and 64:ff9b:1::/48
        if (b0 == 0x00 && b1 == 0x64 && b2 == 0xFF && b3 == 0x9B) {
            return isBlockedIpv4(Arrays.copyOfRange(bytes, 12, 16));
        }

        // Check embedded IPv4 via standard InetAddress unwrap if applicable
        if (prefixZero80 && bytes[10] == 0 && bytes[11] == 0) {
            try {
                InetAddress embedded = InetAddress.getByAddress(Arrays.copyOfRange(bytes, 12, 16));
                return isBlocked(embedded);
            } catch (UnknownHostException ignored) {
                return true;
            }
        }

        return false;
    }
}
