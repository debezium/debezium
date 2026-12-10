/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.ai.decision.google;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.ObjectMapper;

import io.debezium.DebeziumException;
import io.debezium.ai.decision.DecisionToHeaders;
import io.debezium.ai.decision.ProductRecords;
import io.debezium.ai.decision.api.ChoiceAnswer;
import io.debezium.ai.decision.api.DecisionException;
import io.debezium.ai.decision.api.DecisionRequest;
import io.debezium.ai.decision.api.DecisionService;
import io.debezium.ai.decision.api.YesNoAnswer;
import io.debezium.ai.decision.google.FakeGoogleServer.Reply;
import io.debezium.config.Configuration;

/**
 * Runs the Google provider end to end, through the HTTP engine and through the SMT,
 * against a real in-process HTTP server standing in for the Google Decisions API.
 *
 * @author Jiri Pechanec
 */
public class GoogleDecisionServiceIT {

    private static final String PREFIX = "__debezium.ai.decision.";
    private static final String API_KEY = "fake-google-key-5555";
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private FakeGoogleServer server;
    private DecisionService service;
    private DecisionToHeaders<SourceRecord> smt;

    @BeforeEach
    public void startServer() throws IOException {
        server = new FakeGoogleServer();
    }

    @AfterEach
    public void cleanUp() {
        if (service != null) {
            service.close();
        }
        if (smt != null) {
            smt.close();
        }
        server.close();
    }

    private static String fixture(final String name) throws IOException {
        try (InputStream stream = GoogleDecisionServiceIT.class.getResourceAsStream("/google/" + name)) {
            assertThat(stream).as("fixture %s", name).isNotNull();
            return new String(stream.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    private static DecisionRequest request() {
        return new DecisionRequest(GoogleRequestMapperTest.mixedState(),
                List.of(GoogleRequestMapperTest.categoryQuestion(), GoogleRequestMapperTest.severityQuestion(), GoogleRequestMapperTest.emergencyQuestion()));
    }

    private DecisionService service(final String... keyValues) {
        final Map<String, String> values = new LinkedHashMap<>();
        values.put("google.api.key", API_KEY);
        values.put("google.base.url", server.baseUrl());
        values.put("google.retry.initial.delay.ms", "1");
        values.put("google.retry.max.delay.ms", "5");
        for (var i = 0; i < keyValues.length; i += 2) {
            values.put(keyValues[i], keyValues[i + 1]);
        }
        service = new GoogleDecisionServiceFactory().create(Configuration.from(values), request().questions());
        return service;
    }

    @Test
    public void shouldSendTheExpectedRequestAndParseTheAnswers() throws Exception {
        server.respondAlways(Reply.ok(fixture("response-mixed.json")));

        final var response = service().decide(request());

        assertThat(server.requests()).hasSize(1);
        final var received = server.requests().get(0);
        assertThat(received.method()).isEqualTo("POST");
        assertThat(received.path()).isEqualTo("/v1beta/decisions");
        assertThat(received.header("x-goog-api-key")).isEqualTo(API_KEY);
        assertThat(received.header("Authorization")).isNull();
        assertThat(received.header("Content-Type")).isEqualTo("application/json");
        assertThat(MAPPER.readTree(received.body())).isEqualTo(MAPPER.readTree(fixture("request-mixed.json")));

        assertThat(response.model()).isEqualTo("gemini-decision-1");
        assertThat(((ChoiceAnswer) response.answers().get("category")).choice()).isEqualTo("SAFETY");
        assertThat(((YesNoAnswer) response.answers().get("emergency")).probability()).isEqualTo(0.12);
    }

    @Test
    public void shouldRetryAServiceUnavailableResponse() throws Exception {
        final var ok = fixture("response-mixed.json");
        server.respond(n -> n == 1 ? Reply.status(503, "{\"error\":{\"code\":503,\"message\":\"overloaded\"}}") : Reply.ok(ok));

        final var response = service().decide(request());

        assertThat(server.requestCount()).isEqualTo(2);
        assertThat(response.answers()).hasSize(3);
    }

    @Test
    public void shouldRetryATooManyRequestsResponseAndGiveUpAfterTheMaximumAttempts() {
        server.respondAlways(Reply.status(429, "{\"error\":{\"code\":429,\"message\":\"quota exceeded\"}}"));

        assertThatThrownBy(() -> service("google.retry.max.attempts", "3").decide(request()))
                .isInstanceOfSatisfying(DecisionException.class, e -> {
                    assertThat(e.isRetriable()).isTrue();
                    assertThat(e.httpStatus()).isEqualTo(429);
                })
                .hasMessageContaining("quota exceeded").hasMessageContaining("after 3 attempts");
        assertThat(server.requestCount()).isEqualTo(3);
    }

    @Test
    public void shouldNotRetryAContentBlockedRequest() {
        server.respondAlways(Reply.status(400, "{\"error\":{\"code\":\"safety\",\"message\":\"The input was blocked\"}}"));

        assertThatThrownBy(() -> service().decide(request()))
                .isInstanceOfSatisfying(DecisionException.class, e -> {
                    assertThat(e.isRetriable()).isFalse();
                    assertThat(e.httpStatus()).isEqualTo(400);
                })
                .hasMessage("Google request failed with HTTP status 400: The input was blocked (safety)");
        assertThat(server.requestCount()).isEqualTo(1);
    }

    @Test
    public void shouldNotRetryAContentBlockReportedWithAServerErrorStatus() {
        server.respondAlways(Reply.status(500, "{\"error\":{\"code\":\"PROHIBITED_CONTENT\",\"message\":\"blocked\"}}"));

        assertThatThrownBy(() -> service().decide(request())).isInstanceOfSatisfying(DecisionException.class, e -> assertThat(e.isRetriable()).isFalse());
        assertThat(server.requestCount()).isEqualTo(1);
    }

    @Test
    public void shouldNotRetryABadRequestAndShouldRedactTheKey() {
        server.respondAlways(Reply.status(400, "{\"error\":{\"code\":400,\"message\":\"API key " + API_KEY + " not valid\"}}"));

        assertThatThrownBy(() -> service().decide(request()))
                .isInstanceOf(DecisionException.class)
                .hasMessageNotContaining(API_KEY)
                .hasMessage("Google request failed with HTTP status 400: API key *** not valid (400)");
        assertThat(server.requestCount()).isEqualTo(1);
    }

    @Test
    public void shouldReportTheStatusWhenTheErrorBodyHasNoDetails() {
        server.respondAlways(Reply.status(404, "not json"));

        assertThatThrownBy(() -> service().decide(request())).hasMessage("Google request failed with HTTP status 404");
    }

    @Test
    public void shouldFailOnAnInvalidSuccessResponseWithoutRetry() {
        server.respondAlways(Reply.ok("{\"answers\":{}}"));

        assertThatThrownBy(() -> service().decide(request())).isInstanceOfSatisfying(DecisionException.class, e -> assertThat(e.isRetriable()).isFalse());
        assertThat(server.requestCount()).isEqualTo(1);
    }

    @Test
    public void shouldDecorateTheRecordThroughTheSmt() throws Exception {
        server.respondAlways(Reply.ok(fixture("response-mixed.json")));
        smt = new DecisionToHeaders<>();
        smt.configure(smtConfig());

        final var result = smt.apply(ProductRecords.create("Space heater", "Heats a room, may overheat"));

        final var headers = result.headers();
        assertThat(headers.lastWithName(PREFIX + "status").value()).isEqualTo("SUCCESS");
        assertThat(headers.lastWithName(PREFIX + "model").value()).isEqualTo("gemini-decision-1");
        assertThat(headers.lastWithName(PREFIX + "category").value()).isEqualTo("SAFETY");
        assertThat(headers.lastWithName(PREFIX + "severity").value()).isEqualTo(1.23);
        assertThat(headers.lastWithName(PREFIX + "emergency").value()).isEqualTo(0.12);
        assertThat(server.requests().get(0).header("x-goog-api-key")).isEqualTo(API_KEY);
        assertThat(MAPPER.readTree(server.requests().get(0).body())).isEqualTo(MAPPER.readTree(fixture("request-mixed.json")));
    }

    @Test
    public void shouldFailTheRecordWithoutExposingTheKeyOrTheState() {
        server.respondAlways(Reply.status(400, "{\"error\":{\"code\":\"safety\",\"message\":\"blocked\"}}"));
        smt = new DecisionToHeaders<>();
        smt.configure(smtConfig());

        assertThatThrownBy(() -> smt.apply(ProductRecords.create("Space heater", "Heats a room, may overheat")))
                .isInstanceOf(DebeziumException.class)
                .hasMessageNotContaining(API_KEY)
                .hasMessageNotContaining("Space heater");
        assertThat(server.requestCount()).isEqualTo(1);
    }

    private Map<String, String> smtConfig() {
        final Map<String, String> config = new LinkedHashMap<>();
        config.put("decision.provider", "google");
        config.put("google.api.key", API_KEY);
        config.put("google.base.url", server.baseUrl());
        config.put("google.retry.initial.delay.ms", "1");
        config.put("google.retry.max.delay.ms", "5");
        config.put("state.fields", "after.name,after.description");
        config.put("questions", "category,severity,emergency");
        config.put("questions.category.type", "choice");
        config.put("questions.category.instructions", "Which team should handle this product change?");
        config.put("questions.category.criteria.MARKETING", "Promotion and positioning");
        config.put("questions.category.criteria.SAFETY", "Hazards and recalls");
        config.put("questions.category.criteria.SHIPPING", "Logistics and delivery");
        config.put("questions.severity.type", "score");
        config.put("questions.severity.instructions", "How severe is the issue described by the product?");
        config.put("questions.severity.criteria.0", "Cosmetic");
        config.put("questions.severity.criteria.1", "Needs attention");
        config.put("questions.severity.criteria.2", "Dangerous");
        config.put("questions.emergency.type", "yesno");
        config.put("questions.emergency.instructions", "Does the product require immediate intervention?");
        return config;
    }
}
