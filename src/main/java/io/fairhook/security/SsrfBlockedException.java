package io.fairhook.security;

import java.net.UnknownHostException;

/**
 * Thrown at the HTTP socket/DNS layer when a target host resolves to a disallowed internal or
 * reserved network address (SSRF / DNS rebinding defense).
 */
public class SsrfBlockedException extends UnknownHostException {

    public SsrfBlockedException(String message) {
        super(message);
    }
}
