/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.ai.decision.google;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.fasterxml.jackson.databind.node.ObjectNode;

import io.debezium.ai.decision.api.ChoiceAnswer;
import io.debezium.ai.decision.api.DecisionException;
import io.debezium.ai.decision.api.Question;
import io.debezium.ai.decision.api.ScoreAnswer;
import io.debezium.ai.decision.api.Usage;
import io.debezium.ai.decision.api.YesNoAnswer;

/**
 * Tests of {@link GoogleResponseParser}.
 *
 * @author Jiri Pechanec
 */
public class GoogleResponseParserTest {

    private static final List<Question> ALL = List.of(GoogleRequestMapperTest.categoryQuestion(), GoogleRequestMapperTest.severityQuestion(),
            GoogleRequestMapperTest.emergencyQuestion());

    private final GoogleResponseParser parser = new GoogleResponseParser("configured-model");

    private static ObjectNode mixed() throws IOException {
        return (ObjectNode) GoogleRequestMapperTest.fixture("response-mixed.json");
    }

    private DecisionException failure(final String body) {
        final var thrown = assertThrows(DecisionException.class, () -> parser.parse(body, ALL));
        assertThat(thrown.isRetriable()).isFalse();
        return thrown;
    }

    @Test
    public void shouldParseAllAnswerTypes() throws Exception {
        final var response = parser.parse(mixed().toString(), ALL);

        assertThat(response.model()).isEqualTo("gemini-decision-1");
        assertThat(response.usage()).isEqualTo(new Usage(120, 0));
        assertThat(response.answers()).containsOnlyKeys("category", "severity", "emergency");

        final var category = (ChoiceAnswer) response.answers().get("category");
        assertThat(category.choice()).isEqualTo("SAFETY");
        assertThat(category.confidence()).isEqualTo(0.91);
        assertThat(category.probabilities()).containsEntry("MARKETING", 0.02).containsEntry("SAFETY", 0.95).containsEntry("SHIPPING", 0.03);

        final var severity = (ScoreAnswer) response.answers().get("severity");
        assertThat(severity.score()).isEqualTo(1.23);
        assertThat(severity.confidence()).isEqualTo(0.8);
        assertThat(severity.probabilities()).containsOnlyKeys(0, 1, 2).containsEntry(0, 0.2).containsEntry(1, 0.37).containsEntry(2, 0.43);

        final var emergency = (YesNoAnswer) response.answers().get("emergency");
        assertThat(emergency.probability()).isEqualTo(0.12);
    }

    @Test
    public void shouldIgnoreTheLegendAndUnknownFields() throws Exception {
        final var body = mixed();
        ((ObjectNode) body.at("/answers/category")).put("unexpected", "value");
        body.put("another", 1);

        final var response = parser.parse(body.toString(), ALL);

        assertThat(response.answers()).hasSize(3);
        assertThat(body.at("/answers/severity").has("legend")).isTrue();
    }

    @Test
    public void shouldUseTheConfiguredModelWhenTheBodyHasNone() throws Exception {
        final var body = mixed();
        body.remove("model");

        assertThat(parser.parse(body.toString(), ALL).model()).isEqualTo("configured-model");
    }

    @Test
    public void shouldAcceptAnswersWithoutType() throws Exception {
        final var body = mixed();
        body.at("/answers").forEach(answer -> ((ObjectNode) answer).remove("type"));

        assertThat(parser.parse(body.toString(), ALL).answers()).hasSize(3);
    }

    @Test
    public void shouldMapTheUsageFieldNames() throws Exception {
        final var body = mixed();
        ((ObjectNode) body.get("usage")).put("total_input_tokens", 77).put("total_output_tokens", 5);

        assertThat(parser.parse(body.toString(), ALL).usage()).isEqualTo(new Usage(77, 5));
    }

    @Test
    public void shouldDefaultTheUsageWhenMissing() throws Exception {
        final var body = mixed();
        body.remove("usage");

        assertThat(parser.parse(body.toString(), ALL).usage()).isEqualTo(new Usage(0, 0));
    }

    @ParameterizedTest
    @ValueSource(strings = { "", "   ", "not json", "[1,2]", "\"text\"", "{}", "{\"answers\":[]}" })
    public void shouldRejectMalformedBodies(final String body) {
        failure(body);
    }

    @Test
    public void shouldRejectNullBody() {
        failure(null);
    }

    @Test
    public void shouldRejectUnknownAnswer() throws Exception {
        final var body = mixed();
        ((ObjectNode) body.get("answers")).putObject("surprise").put("type", "noul").put("noul", 0.5);

        assertThat(failure(body.toString())).hasMessageContaining("unknown question 'surprise'");
    }

    @Test
    public void shouldRejectMissingAnswer() throws Exception {
        final var body = mixed();
        ((ObjectNode) body.get("answers")).remove("emergency");

        assertThat(failure(body.toString())).hasMessageContaining("missing answer to question 'emergency'");
    }

    @Test
    public void shouldRejectWrongTypeAndBrokenAnswers() throws Exception {
        final var wrongType = mixed();
        ((ObjectNode) wrongType.at("/answers/emergency")).put("type", "choice");
        assertThat(failure(wrongType.toString())).hasMessageContaining("emergency");

        final var noScore = mixed();
        ((ObjectNode) noScore.at("/answers/severity")).remove("score");
        assertThat(failure(noScore.toString())).hasMessageContaining("severity");

        final var badLevel = mixed();
        ((ObjectNode) badLevel.at("/answers/severity/probabilities")).put("high", 0.1);
        assertThat(failure(badLevel.toString())).hasMessageContaining("non numeric level");

        final var outOfRange = mixed();
        ((ObjectNode) outOfRange.at("/answers/emergency")).put("noul", 1.5);
        assertThat(failure(outOfRange.toString())).hasMessageContaining("emergency");
    }

    @Test
    public void shouldNotLeakTheBodyInMessages() {
        final var secret = "secret-content-4711";

        assertThat(failure("{\"answers\":{\"category\":{\"choice\":\"" + secret + "\"}}}").getMessage()).doesNotContain(secret);
        assertThat(failure("not json " + secret).getMessage()).doesNotContain(secret);
    }
}
