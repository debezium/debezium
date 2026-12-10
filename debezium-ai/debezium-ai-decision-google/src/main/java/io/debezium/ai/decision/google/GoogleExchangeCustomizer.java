/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.ai.decision.google;

import java.io.IOException;
import java.net.http.HttpRequest;
import java.util.Locale;
import java.util.Set;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.debezium.ai.decision.http.HttpExchangeCustomizer;

/**
 * Adapts the shared HTTP exchange to the Google Decisions API: the {@code x-goog-api-key} authentication header,
 * the {@code {"error": {"code": ..., "message": ...}}} error body and the permanent content block errors.
 *
 * @author Jiri Pechanec
 */
final class GoogleExchangeCustomizer implements HttpExchangeCustomizer {

    static final String API_KEY_HEADER = "x-goog-api-key";
    static final String USER_AGENT = "debezium-ai-decision-google";

    /**
     * Error codes of a content block, such a request is rejected permanently.
     */
    private static final Set<String> CONTENT_BLOCK_CODES = Set.of("safety", "prohibited_content", "blocklist", "image_safety", "content_blocked");

    private static final int MAX_DETAIL_LENGTH = 300;
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final String apiKey;

    GoogleExchangeCustomizer(final String apiKey) {
        this.apiKey = apiKey;
    }

    @Override
    public void addHeaders(final HttpRequest.Builder builder) {
        builder.header("User-Agent", USER_AGENT);
        if (apiKey != null) {
            builder.header(API_KEY_HEADER, apiKey);
        }
    }

    @Override
    public boolean isRetriable(final int status, final String body) {
        return isRetriable(status) && !isContentBlock(body);
    }

    /**
     * Extracts the {@code error.message} and the {@code error.code} of the error body.
     */
    @Override
    public String errorDetail(final String body, final String secret) {
        final var error = error(body);
        if (error == null) {
            return "";
        }
        final var text = new StringBuilder();
        final var message = error.path("message");
        if (message.isTextual()) {
            text.append(message.asText());
        }
        final var code = error.path("code");
        if (code.isTextual() || code.isNumber()) {
            text.append(text.isEmpty() ? "" : " ").append('(').append(code.asText()).append(')');
        }
        final var redacted = secret == null ? text.toString() : text.toString().replace(secret, "***");
        final var singleLine = redacted.replaceAll("\\p{Cntrl}+", " ").trim();
        return singleLine.length() > MAX_DETAIL_LENGTH ? singleLine.substring(0, MAX_DETAIL_LENGTH) : singleLine;
    }

    private static boolean isContentBlock(final String body) {
        final var error = error(body);
        if (error == null) {
            return false;
        }
        final var code = error.path("code");
        return code.isTextual() && CONTENT_BLOCK_CODES.contains(code.asText().toLowerCase(Locale.ROOT));
    }

    private static JsonNode error(final String body) {
        if (body == null || body.isBlank()) {
            return null;
        }
        try {
            final var root = MAPPER.readTree(body);
            if (root == null || !root.isObject()) {
                return null;
            }
            final var error = root.path("error");
            return error.isObject() ? error : null;
        }
        catch (IOException e) {
            return null;
        }
    }
}
