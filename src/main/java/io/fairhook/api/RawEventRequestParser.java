package io.fairhook.api;

import io.fairhook.service.DomainExceptions.BadRequestException;
import io.fairhook.service.DomainExceptions.PayloadTooLargeException;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.util.Arrays;
import java.util.UUID;

/**
 * Parses {@code POST /events} requests while preserving the exact raw UTF-8 bytes of the
 * {@code payload} JSON value so HMAC signatures are computed over identical bytes to those received.
 */
@Component
public class RawEventRequestParser {

    private final ObjectMapper objectMapper;

    public RawEventRequestParser(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    public record ParsedEvent(
            UUID endpointId,
            String idempotencyKey,
            String eventType,
            byte[] rawPayloadBytes
    ) {
    }

    public ParsedEvent parse(byte[] rawBody, int maxPayloadBytes) {
        if (rawBody == null || rawBody.length == 0) {
            throw new BadRequestException("Request body must not be empty");
        }

        JsonNode root;
        try {
            root = objectMapper.readTree(rawBody);
        } catch (JacksonException ex) {
            throw new BadRequestException("Malformed JSON request body");
        }

        if (root == null || !root.isObject()) {
            throw new BadRequestException("Request body must be a JSON object");
        }

        UUID endpointId = parseUuid(requireText(root, "endpointId", 64), "endpointId");
        String idempotencyKey = requireText(root, "idempotencyKey", 255);
        String eventType = requireText(root, "eventType", 128);

        JsonNode payloadNode = root.get("payload");
        if (payloadNode == null || payloadNode.isNull()) {
            throw new BadRequestException("Field 'payload' is required and must not be null");
        }

        byte[] payloadBytes = extractRawFieldBytes(rawBody, "payload");
        if (payloadBytes == null || payloadBytes.length == 0) {
            throw new BadRequestException("Field 'payload' could not be extracted");
        }
        if (payloadBytes.length > maxPayloadBytes) {
            throw new PayloadTooLargeException(
                    "Payload size " + payloadBytes.length + " bytes exceeds limit of " + maxPayloadBytes + " bytes");
        }

        return new ParsedEvent(endpointId, idempotencyKey, eventType, payloadBytes);
    }

    private byte[] extractRawFieldBytes(byte[] rawBody, String targetField) {
        int i = skipWhitespace(rawBody, 0);
        if (i >= rawBody.length || rawBody[i] != '{') {
            throw new BadRequestException("Expected JSON object");
        }
        i = skipWhitespace(rawBody, i + 1);
        if (i < rawBody.length && rawBody[i] == '}') {
            return null;
        }

        byte[] matched = null;
        while (i < rawBody.length) {
            i = skipWhitespace(rawBody, i);
            if (i >= rawBody.length || rawBody[i] != '"') {
                throw new BadRequestException("Expected JSON property name");
            }
            int keyStart = i;
            int keyEnd = scanStringEnd(rawBody, keyStart);
            String key = objectMapper.readValue(rawBody, keyStart, keyEnd - keyStart, String.class);

            i = skipWhitespace(rawBody, keyEnd);
            if (i >= rawBody.length || rawBody[i] != ':') {
                throw new BadRequestException("Expected ':' after property name");
            }
            int valueStart = skipWhitespace(rawBody, i + 1);
            int valueEnd = scanValueEnd(rawBody, valueStart);

            if (targetField.equals(key)) {
                matched = Arrays.copyOfRange(rawBody, valueStart, valueEnd);
            }

            i = skipWhitespace(rawBody, valueEnd);
            if (i < rawBody.length && rawBody[i] == ',') {
                i++;
                continue;
            }
            if (i < rawBody.length && rawBody[i] == '}') {
                break;
            }
            throw new BadRequestException("Unexpected token in JSON object");
        }
        return matched;
    }

    private static int scanValueEnd(byte[] json, int start) {
        if (start >= json.length) {
            throw new BadRequestException("Unexpected end of JSON value");
        }
        byte first = json[start];
        if (first == '"') {
            return scanStringEnd(json, start);
        }
        if (first == '{' || first == '[') {
            return scanContainerEnd(json, start);
        }
        int i = start;
        while (i < json.length) {
            byte b = json[i];
            if (isWhitespace(b) || b == ',' || b == '}' || b == ']') {
                return i;
            }
            i++;
        }
        return i;
    }

    private static int scanStringEnd(byte[] json, int startQuoteIdx) {
        boolean escaped = false;
        for (int i = startQuoteIdx + 1; i < json.length; i++) {
            byte b = json[i];
            if (escaped) {
                escaped = false;
            } else if (b == '\\') {
                escaped = true;
            } else if (b == '"') {
                return i + 1;
            }
        }
        throw new BadRequestException("Unterminated JSON string");
    }

    private static int scanContainerEnd(byte[] json, int startIdx) {
        int depth = 0;
        boolean inString = false;
        boolean escaped = false;
        for (int i = startIdx; i < json.length; i++) {
            byte b = json[i];
            if (inString) {
                if (escaped) {
                    escaped = false;
                } else if (b == '\\') {
                    escaped = true;
                } else if (b == '"') {
                    inString = false;
                }
            } else {
                if (b == '"') {
                    inString = true;
                } else if (b == '{' || b == '[') {
                    depth++;
                } else if (b == '}' || b == ']') {
                    depth--;
                    if (depth == 0) {
                        return i + 1;
                    }
                }
            }
        }
        throw new BadRequestException("Unterminated JSON container");
    }

    private static int skipWhitespace(byte[] json, int idx) {
        int i = idx;
        while (i < json.length && isWhitespace(json[i])) {
            i++;
        }
        return i;
    }

    private static boolean isWhitespace(byte b) {
        return b == ' ' || b == '\t' || b == '\r' || b == '\n';
    }

    private static String requireText(JsonNode root, String fieldName, int maxLength) {
        JsonNode node = root.get(fieldName);
        if (node == null || node.isNull() || !node.isString()) {
            throw new BadRequestException("Field '" + fieldName + "' is required and must be a string");
        }
        String value = node.asString().trim();
        if (value.isEmpty()) {
            throw new BadRequestException("Field '" + fieldName + "' must not be blank");
        }
        if (value.length() > maxLength) {
            throw new BadRequestException("Field '" + fieldName + "' exceeds max length of " + maxLength);
        }
        return value;
    }

    private static UUID parseUuid(String raw, String fieldName) {
        try {
            return UUID.fromString(raw);
        } catch (IllegalArgumentException ex) {
            throw new BadRequestException("Field '" + fieldName + "' must be a valid UUID");
        }
    }
}
