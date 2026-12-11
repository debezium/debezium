/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.ai.decision.http;

import java.net.http.HttpRequest;

/**
 * Provider specific parts of an HTTP exchange of {@link HttpDecisionService}.
 *
 * @author Jiri Pechanec
 */
public interface HttpExchangeCustomizer {

    /**
     * Adds the provider specific headers, for example the authentication, to the request.
     */
    void addHeaders(HttpRequest.Builder builder);

    /**
     * Extracts a short, single line description of a failure from the body of an error response.
     * The description must contain neither the state nor the API key.
     *
     * @return the description or an empty string if the body provides none
     */
    String errorDetail(String body, String apiKey);

    /**
     * @return {@code true} if a repeated attempt after the HTTP status may succeed
     */
    default boolean isRetriable(final int status) {
        return status == 429 || status == 529 || status >= 500;
    }

    /**
     * Decides about a repeated attempt after an error response. A provider overrides this method
     * if the body of the response, for example a permanent content block, changes the decision.
     * The body must not be propagated to any message or log.
     *
     * @return {@code true} if a repeated attempt after the error response may succeed
     */
    default boolean isRetriable(final int status, final String body) {
        return isRetriable(status);
    }
}
