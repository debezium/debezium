/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.ai.decision.systemone;

import java.io.IOException;
import java.net.http.HttpRequest;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.debezium.ai.decision.api.DecisionException;
import io.debezium.ai.decision.api.DecisionRequest;
import io.debezium.ai.decision.api.DecisionResponse;
import io.debezium.ai.decision.api.DecisionService;
import io.debezium.ai.decision.http.HttpDecisionService;
import io.debezium.ai.decision.http.HttpDecisionSettings;
import io.debezium.ai.decision.http.HttpExchangeCustomizer;

/**
 * {@link DecisionService} calling a System One {@code POST /v1/systemone} endpoint.
 * One call answers all the questions of the request. The HTTP status 429, 529 and 5xx and the I/O failures
 * are retried with an exponential backoff, all the other failures are final.
 * The HTTP exchange is executed by the shared {@link HttpDecisionService}, this class provides the System One wire format.
 * The API key is never part of any message, log or {@link #toString()}.
 * The service is safe for use from multiple threads.
 *
 * @author Jiri Pechanec
 */
class SystemOneDecisionService implements DecisionService {

    static final String LONG_CONTEXT_HEADER = "TypeSafe-Danger-Zone-Long-Context";
    static final String USER_AGENT = "debezium-ai-jev";

    private static final int MAX_DETAIL_LENGTH = 300;
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final SystemOneSettings settings;
    private final HttpDecisionService delegate;

    SystemOneDecisionService(final SystemOneSettings settings) {
        this.settings = settings;
        final var httpSettings = new HttpDecisionSettings(settings.provider(), settings.endpoint(), settings.apiKey(), settings.requestTimeout(),
                settings.connectTimeout(), settings.maxAttempts(), settings.initialDelay(), settings.maxDelay());
        final var requestMapper = new SystemOneRequestMapper(settings.model(), settings.provider(), settings.maxScoreLevels());
        this.delegate = new HttpDecisionService(httpSettings, requestMapper::toJson, SystemOneResponseParser::parse, new SystemOneExchangeCustomizer());
    }

    @Override
    public DecisionResponse decide(final DecisionRequest request) throws DecisionException {
        return delegate.decide(request);
    }

    @Override
    public void close() {
        delegate.close();
    }

    @Override
    public String toString() {
        return "SystemOneDecisionService[" + settings + "]";
    }

    private class SystemOneExchangeCustomizer implements HttpExchangeCustomizer {

        @Override
        public void addHeaders(final HttpRequest.Builder builder) {
            builder.header("User-Agent", USER_AGENT);
            if (settings.apiKey() != null) {
                builder.header("Authorization", "Bearer " + settings.apiKey());
            }
            if (settings.longContext()) {
                builder.header(LONG_CONTEXT_HEADER, "true");
            }
        }

        /**
         * Extracts the {@code detail} of the error body. Only the text of the detail or the messages of the validation
         * errors are used, as the validation errors may echo the submitted state.
         */
        @Override
        public String errorDetail(final String body, final String apiKey) {
            if (body == null || body.isBlank()) {
                return "";
            }
            try {
                final var root = MAPPER.readTree(body);
                if (root == null || !root.isObject()) {
                    return "";
                }
                final var detail = root.path("detail");
                final var text = new StringBuilder();
                if (detail.isTextual()) {
                    text.append(detail.asText());
                }
                else if (detail.isArray()) {
                    for (final var item : detail) {
                        final JsonNode message = item.path("msg");
                        if (message.isTextual()) {
                            text.append(text.isEmpty() ? "" : "; ").append(message.asText());
                        }
                    }
                }
                final var redacted = apiKey == null ? text.toString() : text.toString().replace(apiKey, "***");
                final var singleLine = redacted.replaceAll("\\p{Cntrl}+", " ").trim();
                return singleLine.length() > MAX_DETAIL_LENGTH ? singleLine.substring(0, MAX_DETAIL_LENGTH) : singleLine;
            }
            catch (IOException e) {
                return "";
            }
        }
    }
}
