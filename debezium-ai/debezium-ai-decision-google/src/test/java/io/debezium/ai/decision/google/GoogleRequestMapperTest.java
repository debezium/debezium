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
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.SequencedMap;

import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.debezium.ai.decision.api.ChoiceQuestion;
import io.debezium.ai.decision.api.DecisionException;
import io.debezium.ai.decision.api.DecisionRequest;
import io.debezium.ai.decision.api.Question;
import io.debezium.ai.decision.api.ScoreQuestion;
import io.debezium.ai.decision.api.YesNoQuestion;

/**
 * Tests of {@link GoogleRequestMapper}.
 *
 * @author Jiri Pechanec
 */
public class GoogleRequestMapperTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    static JsonNode fixture(final String name) throws IOException {
        try (InputStream stream = GoogleRequestMapperTest.class.getResourceAsStream("/google/" + name)) {
            assertThat(stream).as("fixture %s", name).isNotNull();
            return MAPPER.readTree(stream);
        }
    }

    private static GoogleRequestMapper mapper() {
        return new GoogleRequestMapper("gemini-decision-1", "Google", 255);
    }

    private static JsonNode map(final DecisionRequest request) throws IOException {
        return MAPPER.readTree(mapper().toJson(request));
    }

    static ChoiceQuestion categoryQuestion() {
        final SequencedMap<String, String> options = new LinkedHashMap<>();
        options.put("MARKETING", "Promotion and positioning");
        options.put("SAFETY", "Hazards and recalls");
        options.put("SHIPPING", "Logistics and delivery");
        return new ChoiceQuestion("category", "Which team should handle this product change?", options);
    }

    static ScoreQuestion severityQuestion() {
        return new ScoreQuestion("severity", "How severe is the issue described by the product?", List.of("Cosmetic", "Needs attention", "Dangerous"));
    }

    static YesNoQuestion emergencyQuestion() {
        return new YesNoQuestion("emergency", "Does the product require immediate intervention?", null, null);
    }

    static Map<String, Object> mixedState() {
        final Map<String, Object> state = new LinkedHashMap<>();
        state.put("after.name", "Space heater");
        state.put("after.description", "Heats a room, may overheat");
        return state;
    }

    @Test
    public void shouldMapMixedRequest() throws Exception {
        final var request = new DecisionRequest(mixedState(), List.of(categoryQuestion(), severityQuestion(), emergencyQuestion()));

        final var json = map(request);

        assertThat(json).isEqualTo(fixture("request-mixed.json"));
        assertThat(json.has("state")).isFalse();
        assertThat(json.at("/questions/emergency").has("criteria")).isFalse();
    }

    @Test
    public void shouldSendTheStateAsOneTextBlock() throws Exception {
        final var json = map(new DecisionRequest(mixedState(), List.of(emergencyQuestion())));

        assertThat(json.get("model").asText()).isEqualTo("gemini-decision-1");
        assertThat(json.get("input").size()).isEqualTo(2);
        assertThat(json.at("/input/type").asText()).isEqualTo("text");
        // a structured state is serialized as a compact JSON
        assertThat(json.at("/input/text").asText()).isEqualTo("{\"after.name\":\"Space heater\",\"after.description\":\"Heats a room, may overheat\"}");
    }

    @Test
    public void shouldSendATextStateVerbatim() throws Exception {
        final var text = "I was \"charged\" twice\nplease refund";

        final var json = map(new DecisionRequest(text, List.of(emergencyQuestion())));

        assertThat(json.at("/input/type").asText()).isEqualTo("text");
        assertThat(json.at("/input/text").asText()).isEqualTo(text);
    }

    @Test
    public void shouldMapYesNoDescriptionsToTrueAndFalseDescription() throws Exception {
        final var request = new DecisionRequest("state", List.of(
                new YesNoQuestion("billing", "Is this a billing problem?", "A payment is involved", "No payment is involved"),
                new YesNoQuestion("onlyYes", "Is it?", "Yes means this", null)));

        final var json = map(request);

        assertThat(json.at("/questions/billing/type").asText()).isEqualTo("noul");
        assertThat(json.at("/questions/billing/criteria/true_description").asText()).isEqualTo("A payment is involved");
        assertThat(json.at("/questions/billing/criteria/false_description").asText()).isEqualTo("No payment is involved");
        assertThat(json.at("/questions/onlyYes/criteria/true_description").asText()).isEqualTo("Yes means this");
        assertThat(json.at("/questions/onlyYes/criteria").has("false_description")).isFalse();
    }

    @Test
    public void shouldKeepOptionAndLevelOrder() {
        final SequencedMap<String, String> options = new LinkedHashMap<>();
        options.put("zeta", "z");
        options.put("alpha", "a");
        options.put("mid", "m");
        final var request = new DecisionRequest("state", List.of(new ChoiceQuestion("q", "text", options),
                new ScoreQuestion("s", "text", List.of("third", "first", "second"))));

        final var json = mapper().toJson(request);

        assertThat(json.indexOf("zeta")).isLessThan(json.indexOf("alpha"));
        assertThat(json.indexOf("alpha")).isLessThan(json.indexOf("mid"));
        assertThat(json.indexOf("third")).isLessThan(json.indexOf("first"));
        assertThat(json.indexOf("first")).isLessThan(json.indexOf("second"));
    }

    @Test
    public void shouldMapScalarsAndNullInState() throws Exception {
        final Map<String, Object> state = new LinkedHashMap<>();
        state.put("int", 1);
        state.put("long", 2L);
        state.put("double", 1.5d);
        state.put("bool", true);
        state.put("nothing", null);
        state.put("nested", Map.of("list", List.of(1, "two")));

        final var json = map(new DecisionRequest(state, List.of(emergencyQuestion())));
        final var text = MAPPER.readTree(json.at("/input/text").asText());

        assertThat(text.get("int").asInt()).isEqualTo(1);
        assertThat(text.get("long").asLong()).isEqualTo(2L);
        assertThat(text.get("double").asDouble()).isEqualTo(1.5d);
        assertThat(text.get("bool").asBoolean()).isTrue();
        assertThat(text.get("nothing").isNull()).isTrue();
        assertThat(text.at("/nested/list/1").asText()).isEqualTo("two");
    }

    @Test
    public void shouldRejectNonFiniteNumbers() {
        final var mapper = mapper();

        assertThatThrownBy(() -> mapper.toJson(new DecisionRequest(Map.of("x", Double.NaN), List.of(emergencyQuestion()))))
                .isInstanceOf(DecisionException.class).hasMessageContaining("non finite").matches(e -> !((DecisionException) e).isRetriable());
        assertThatThrownBy(() -> mapper.toJson(new DecisionRequest(Map.of("x", Float.POSITIVE_INFINITY), List.of(emergencyQuestion()))))
                .isInstanceOf(DecisionException.class);
    }

    @Test
    public void shouldRejectTooDeepState() {
        Object state = "leaf";
        for (var i = 0; i < GoogleRequestMapper.MAX_JSON_NESTING; i++) {
            state = Map.of("k", state);
        }
        final var request = new DecisionRequest(state, List.of(emergencyQuestion()));

        assertThatThrownBy(() -> mapper().toJson(request)).isInstanceOf(DecisionException.class).hasMessageContaining("nesting")
                .matches(e -> !((DecisionException) e).isRetriable());
    }

    @Test
    public void shouldAcceptStateAtTheNestingLimit() {
        // the leaf is the last allowed level
        Object state = "leaf";
        for (var i = 0; i < GoogleRequestMapper.MAX_JSON_NESTING - 1; i++) {
            state = Map.of("k", state);
        }
        final var request = new DecisionRequest(state, List.of(emergencyQuestion()));

        assertThat(mapper().toJson(request)).contains("leaf");
    }

    @Test
    public void shouldRejectUnsupportedStateValue() {
        assertThatThrownBy(() -> mapper().toJson(new DecisionRequest(new Object[]{ 1 }, List.of(emergencyQuestion()))))
                .isInstanceOf(DecisionException.class).hasMessageContaining("unsupported");
        assertThatThrownBy(() -> mapper().toJson(new DecisionRequest(Map.of(1, "x"), List.of(emergencyQuestion()))))
                .isInstanceOf(DecisionException.class).hasMessageContaining("non-string key");
    }

    @Test
    public void shouldReportLimitViolations() {
        final SequencedMap<String, String> options = new LinkedHashMap<>();
        for (var i = 0; i <= GoogleRequestMapper.MAX_CHOICE_OPTIONS; i++) {
            options.put("o" + i, "");
        }
        final List<String> levels = new ArrayList<>();
        for (var i = 0; i < 256; i++) {
            levels.add("level " + i);
        }
        final Question tooManyOptions = new ChoiceQuestion("c", "text", options);
        final Question tooManyLevels = new ScoreQuestion("s", "text", levels);

        assertThat(GoogleRequestMapper.limitViolation(tooManyOptions, "Google", 255)).contains("255");
        assertThat(GoogleRequestMapper.limitViolation(tooManyLevels, "Google", 255)).contains("255");
        assertThat(GoogleRequestMapper.limitViolation(emergencyQuestion(), "Google", 255)).isNull();
        assertThatThrownBy(() -> mapper().toJson(new DecisionRequest("state", List.of(tooManyLevels))))
                .isInstanceOf(DecisionException.class)
                .matches(e -> !((DecisionException) e).isRetriable());
    }
}
