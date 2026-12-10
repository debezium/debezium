/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.ai.decision.http;

import java.net.URI;
import java.time.Duration;

/**
 * Options of {@link HttpDecisionService}. The API key is never part of {@link #toString()}.
 *
 * @param provider display name of the provider used in messages
 * @param endpoint URL the requests are posted to
 * @param apiKey API key, may be {@code null}
 * @param requestTimeout timeout of a single request
 * @param connectTimeout timeout of the connection
 * @param maxAttempts maximum number of attempts including the first one
 * @param initialDelay delay before the first retry
 * @param maxDelay upper bound of the delay between two attempts
 *
 * @author Jiri Pechanec
 */
public record HttpDecisionSettings(String provider,
        URI endpoint,
        String apiKey,
        Duration requestTimeout,
        Duration connectTimeout,
        int maxAttempts,
        Duration initialDelay,
        Duration maxDelay) {

    @Override
    public String toString() {
        return "HttpDecisionSettings[provider=" + provider + ", endpoint=" + endpoint + ", requestTimeout=" + requestTimeout + ", connectTimeout=" + connectTimeout
                + ", maxAttempts=" + maxAttempts + ", initialDelay=" + initialDelay + ", maxDelay=" + maxDelay + "]";
    }
}
