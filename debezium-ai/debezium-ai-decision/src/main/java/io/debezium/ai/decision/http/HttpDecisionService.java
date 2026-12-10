/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.ai.decision.http;

import java.io.IOException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.ai.decision.api.DecisionException;
import io.debezium.ai.decision.api.DecisionRequest;
import io.debezium.ai.decision.api.DecisionResponse;
import io.debezium.ai.decision.api.DecisionService;

/**
 * {@link DecisionService} posting the request as JSON to an HTTP endpoint. One call answers all the questions of the request.
 * The wire format and the provider specific parts of the exchange are supplied by a {@link RequestBodyMapper},
 * a {@link ResponseBodyParser} and a {@link HttpExchangeCustomizer}.
 * The retriable HTTP statuses, as defined by the customizer, and the I/O failures are retried with an exponential backoff,
 * all the other failures are final.
 * The API key is never part of any message, log or {@link #toString()}.
 * The service is safe for use from multiple threads.
 *
 * @author Jiri Pechanec
 */
public class HttpDecisionService implements DecisionService {

    private static final Logger LOGGER = LoggerFactory.getLogger(HttpDecisionService.class);

    private final HttpDecisionSettings settings;
    private final RequestBodyMapper requestMapper;
    private final ResponseBodyParser responseParser;
    private final HttpExchangeCustomizer customizer;
    private final HttpClient client;

    public HttpDecisionService(final HttpDecisionSettings settings, final RequestBodyMapper requestMapper, final ResponseBodyParser responseParser,
                               final HttpExchangeCustomizer customizer) {
        this.settings = settings;
        this.requestMapper = requestMapper;
        this.responseParser = responseParser;
        this.customizer = customizer;
        this.client = HttpClient.newBuilder()
                .connectTimeout(settings.connectTimeout())
                .build();
    }

    @Override
    public DecisionResponse decide(final DecisionRequest request) throws DecisionException {
        final var body = requestMapper.toJson(request);
        DecisionException last = null;
        for (var attempt = 1; attempt <= settings.maxAttempts(); attempt++) {
            Duration retryAfter = null;
            try {
                final var response = client.send(httpRequest(body), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
                final var status = response.statusCode();
                if (status == 200) {
                    return responseParser.parse(response.body(), request.questions());
                }
                last = failure(status, response.body());
                if (!last.isRetriable()) {
                    throw last;
                }
                retryAfter = retryAfter(response);
            }
            catch (IOException e) {
                // timeouts are IOExceptions too, the message of the exception is deliberately not propagated
                last = new DecisionException(settings.provider() + " request failed: " + e.getClass().getSimpleName(), e, true);
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new DecisionException("Interrupted while waiting for " + settings.provider(), e, false);
            }

            if (attempt < settings.maxAttempts()) {
                final var delay = delay(attempt, retryAfter);
                LOGGER.debug("{} request attempt {} of {} failed ({}), retrying in {} ms", settings.provider(), attempt, settings.maxAttempts(), last.getMessage(),
                        delay.toMillis());
                sleep(delay);
            }
        }
        throw new DecisionException(last.getMessage() + " (after " + settings.maxAttempts() + " attempts)", last, true, last.httpStatus());
    }

    @Override
    public void close() {
        client.close();
    }

    @Override
    public String toString() {
        return "HttpDecisionService[" + settings + "]";
    }

    private HttpRequest httpRequest(final String body) {
        final var builder = HttpRequest.newBuilder(settings.endpoint())
                .timeout(settings.requestTimeout())
                .header("Content-Type", "application/json")
                .header("Accept", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8));
        customizer.addHeaders(builder);
        return builder.build();
    }

    private Duration delay(final int attempt, final Duration retryAfter) {
        final var max = settings.maxDelay();
        if (retryAfter != null) {
            return retryAfter.compareTo(max) > 0 ? max : retryAfter;
        }
        final var multiplier = 1L << Math.min(attempt - 1, 20);
        final var backoff = settings.initialDelay().multipliedBy(multiplier);
        return backoff.compareTo(max) > 0 ? max : backoff;
    }

    private static Duration retryAfter(final HttpResponse<String> response) {
        return response.headers().firstValue("Retry-After").map(value -> {
            try {
                final var seconds = Long.parseLong(value.trim());
                return seconds < 0 ? null : Duration.ofSeconds(seconds);
            }
            catch (NumberFormatException e) {
                // HTTP date form is not supported, the exponential backoff is used
                return null;
            }
        }).orElse(null);
    }

    private void sleep(final Duration delay) {
        try {
            Thread.sleep(delay);
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new DecisionException("Interrupted while waiting for " + settings.provider(), e, false);
        }
    }

    private DecisionException failure(final int status, final String body) {
        final var retriable = customizer.isRetriable(status, body);
        final var detail = customizer.errorDetail(body, settings.apiKey());
        final var message = settings.provider() + " request failed with HTTP status " + status + (detail.isEmpty() ? "" : ": " + detail);
        return new DecisionException(message, retriable, status);
    }
}
