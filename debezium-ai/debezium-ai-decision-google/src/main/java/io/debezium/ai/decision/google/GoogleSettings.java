/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.ai.decision.google;

import java.net.URI;
import java.time.Duration;

import org.apache.kafka.common.config.ConfigException;

import io.debezium.ai.decision.http.HttpDecisionSettings;

/**
 * Validated Google Decisions API options. The API key is never part of {@link #toString()}.
 *
 * @author Jiri Pechanec
 */
record GoogleSettings(String provider,
        String apiKey,
        URI endpoint,
        String model,
        int maxScoreLevels,
        Duration requestTimeout,
        Duration connectTimeout,
        int maxAttempts,
        Duration initialDelay,
        Duration maxDelay) {

    static final String ENDPOINT_PATH = "/v1beta/decisions";

    static URI endpoint(final String baseUrl, final String fieldName) {
        if (baseUrl == null || baseUrl.isBlank()) {
            throw new ConfigException("'" + fieldName + "' must be set to non-empty value.");
        }
        final URI uri;
        try {
            uri = URI.create(baseUrl.trim());
        }
        catch (IllegalArgumentException e) {
            throw new ConfigException("'" + fieldName + "' is not a valid URL.");
        }
        final var scheme = uri.getScheme();
        if (scheme == null || (!scheme.equalsIgnoreCase("http") && !scheme.equalsIgnoreCase("https"))) {
            throw new ConfigException("'" + fieldName + "' has scheme '" + scheme + "'. Only 'http' and 'https' schemes are permitted for security reasons.");
        }
        if (uri.getHost() == null) {
            throw new ConfigException("'" + fieldName + "' must contain a host.");
        }
        if (uri.getRawQuery() != null || uri.getRawFragment() != null) {
            throw new ConfigException("'" + fieldName + "' must not contain a query or fragment.");
        }
        final var base = uri.toString();
        return URI.create((base.endsWith("/") ? base.substring(0, base.length() - 1) : base) + ENDPOINT_PATH);
    }

    HttpDecisionSettings toHttpSettings() {
        return new HttpDecisionSettings(provider, endpoint, apiKey, requestTimeout, connectTimeout, maxAttempts, initialDelay, maxDelay);
    }

    @Override
    public String toString() {
        return "GoogleSettings[endpoint=" + endpoint + ", model=" + model + ", requestTimeout=" + requestTimeout + ", connectTimeout=" + connectTimeout
                + ", maxAttempts=" + maxAttempts + ", initialDelay=" + initialDelay + ", maxDelay=" + maxDelay + "]";
    }
}
