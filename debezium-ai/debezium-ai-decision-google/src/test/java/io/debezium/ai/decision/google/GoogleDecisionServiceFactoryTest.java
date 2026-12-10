/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.ai.decision.google;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.SequencedMap;
import java.util.ServiceLoader;

import org.apache.kafka.common.config.ConfigException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import io.debezium.ai.decision.api.ChoiceQuestion;
import io.debezium.ai.decision.api.Question;
import io.debezium.ai.decision.api.ScoreQuestion;
import io.debezium.ai.decision.spi.DecisionServiceFactory;
import io.debezium.config.Configuration;

/**
 * Tests of {@link GoogleDecisionServiceFactory} and {@link GoogleSettings}.
 *
 * @author Jiri Pechanec
 */
public class GoogleDecisionServiceFactoryTest {

    private static final String API_KEY = "super-secret-key-9876";

    private final GoogleDecisionServiceFactory factory = new GoogleDecisionServiceFactory();

    private static Configuration config(final String... keyValues) {
        final Map<String, String> values = new HashMap<>();
        values.put("google.api.key", API_KEY);
        for (var i = 0; i < keyValues.length; i += 2) {
            values.put(keyValues[i], keyValues[i + 1]);
        }
        return Configuration.from(values);
    }

    private static Configuration withoutKey(final String... keyValues) {
        final Map<String, String> values = new HashMap<>();
        for (var i = 0; i < keyValues.length; i += 2) {
            values.put(keyValues[i], keyValues[i + 1]);
        }
        return Configuration.from(values);
    }

    @Test
    public void shouldBeNamedGoogleAndDiscoverable() {
        assertThat(factory.name()).isEqualTo("google");
        assertThat(factory.getConfigFields().asArray()).extracting(field -> field.name()).allMatch(name -> name.startsWith("google."));
        assertThat(ServiceLoader.load(DecisionServiceFactory.class).stream().map(provider -> provider.get().name())).contains("google");
    }

    @Test
    public void shouldDeclareTheOptionsWithDefaults() {
        final Map<String, Object> defaults = new LinkedHashMap<>();
        for (final var field : factory.getConfigFields().asArray()) {
            defaults.put(field.name(), field.defaultValue());
        }

        assertThat(defaults).containsOnlyKeys("google.api.key", "google.base.url", "google.model", "google.request.timeout.ms", "google.connect.timeout.ms",
                "google.retry.max.attempts", "google.retry.initial.delay.ms", "google.retry.max.delay.ms");
        assertThat(defaults).containsEntry("google.base.url", "https://generativelanguage.googleapis.com")
                .containsEntry("google.model", "gemini-decision-1")
                .containsEntry("google.request.timeout.ms", 10_000)
                .containsEntry("google.connect.timeout.ms", 5_000)
                .containsEntry("google.retry.max.attempts", 3)
                .containsEntry("google.retry.initial.delay.ms", 500)
                .containsEntry("google.retry.max.delay.ms", 10_000);
        assertThat(factory.getConfigFields().asArray()).allMatch(field -> !field.isRequired());
    }

    @Test
    public void shouldApplyDefaults() {
        final var settings = factory.settings(config());

        assertThat(settings.apiKey()).isEqualTo(API_KEY);
        assertThat(settings.endpoint()).hasToString("https://generativelanguage.googleapis.com/v1beta/decisions");
        assertThat(settings.model()).isEqualTo("gemini-decision-1");
        assertThat(settings.maxScoreLevels()).isEqualTo(255);
        assertThat(settings.requestTimeout()).isEqualTo(Duration.ofSeconds(10));
        assertThat(settings.connectTimeout()).isEqualTo(Duration.ofSeconds(5));
        assertThat(settings.maxAttempts()).isEqualTo(3);
        assertThat(settings.initialDelay()).isEqualTo(Duration.ofMillis(500));
        assertThat(settings.maxDelay()).isEqualTo(Duration.ofSeconds(10));
    }

    @Test
    public void shouldReadAllOptions() {
        final var settings = factory.settings(config(
                "google.base.url", "http://localhost:8080/api/",
                "google.model", "gemini-decision-2",
                "google.request.timeout.ms", "1500",
                "google.connect.timeout.ms", "700",
                "google.retry.max.attempts", "5",
                "google.retry.initial.delay.ms", "0",
                "google.retry.max.delay.ms", "250"));

        assertThat(settings.endpoint()).hasToString("http://localhost:8080/api/v1beta/decisions");
        assertThat(settings.model()).isEqualTo("gemini-decision-2");
        assertThat(settings.requestTimeout()).isEqualTo(Duration.ofMillis(1500));
        assertThat(settings.connectTimeout()).isEqualTo(Duration.ofMillis(700));
        assertThat(settings.maxAttempts()).isEqualTo(5);
        assertThat(settings.initialDelay()).isEqualTo(Duration.ZERO);
        assertThat(settings.maxDelay()).isEqualTo(Duration.ofMillis(250));
    }

    @Test
    public void shouldRejectMissingOrBlankKey() {
        assertThatThrownBy(() -> factory.validateConfiguration(withoutKey())).isInstanceOf(ConfigException.class).hasMessageContaining("google.api.key");
        assertThatThrownBy(() -> factory.validateConfiguration(withoutKey("google.api.key", "  "))).isInstanceOf(ConfigException.class)
                .hasMessageContaining("google.api.key");
        assertThatThrownBy(() -> factory.create(withoutKey(), List.of())).isInstanceOf(ConfigException.class).hasMessageContaining("google.api.key");
    }

    @Test
    public void shouldRejectBlankModel() {
        assertThatThrownBy(() -> factory.validateConfiguration(config("google.model", " "))).isInstanceOf(ConfigException.class)
                .hasMessageContaining("google.model");
    }

    @ParameterizedTest
    @ValueSource(strings = { "ftp://example.com", "example.com", "http://", "https://example.com?x=1", "https://example.com#f", "" })
    public void shouldRejectInvalidBaseUrl(final String url) {
        assertThatThrownBy(() -> factory.validateConfiguration(config("google.base.url", url))).isInstanceOf(ConfigException.class)
                .hasMessageContaining("google.base.url");
    }

    @Test
    public void shouldRejectInvalidNumbers() {
        assertThatThrownBy(() -> factory.validateConfiguration(config("google.request.timeout.ms", "abc"))).isInstanceOf(ConfigException.class)
                .hasMessageContaining("google.request.timeout.ms");
        assertThatThrownBy(() -> factory.validateConfiguration(config("google.retry.max.attempts", "0"))).isInstanceOf(ConfigException.class)
                .hasMessageContaining("google.retry.max.attempts");
        assertThatThrownBy(() -> factory.validateConfiguration(config("google.retry.initial.delay.ms", "-1"))).isInstanceOf(ConfigException.class)
                .hasMessageContaining("google.retry.initial.delay.ms");
    }

    @Test
    public void shouldNotExposeTheKeyInToString() {
        final var settings = factory.settings(config());

        assertThat(settings.toString()).doesNotContain(API_KEY);
        assertThat(settings.toHttpSettings().toString()).doesNotContain(API_KEY);
    }

    @Test
    public void shouldRejectChoiceQuestionWithTooManyOptions() {
        final SequencedMap<String, String> options = new LinkedHashMap<>();
        for (var i = 0; i < 256; i++) {
            options.put("o" + i, "");
        }
        final List<Question> questions = List.of(new ChoiceQuestion("category", "text", options));

        assertThatThrownBy(() -> factory.create(config(), questions)).isInstanceOf(ConfigException.class).hasMessageContaining("category").hasMessageContaining("255");
    }

    @Test
    public void shouldRejectScoreQuestionWithTooManyLevels() {
        final List<String> levels = new ArrayList<>();
        for (var i = 0; i < 256; i++) {
            levels.add("level " + i);
        }
        final List<Question> questions = List.of(new ScoreQuestion("severity", "text", levels));

        assertThatThrownBy(() -> factory.create(config(), questions)).isInstanceOf(ConfigException.class).hasMessageContaining("severity").hasMessageContaining("255");
    }

    @Test
    public void shouldAcceptQuestionsAtTheLimits() {
        final SequencedMap<String, String> options = new LinkedHashMap<>();
        for (var i = 0; i < 255; i++) {
            options.put("o" + i, "");
        }
        final List<String> levels = new ArrayList<>();
        for (var i = 0; i < 255; i++) {
            levels.add("level " + i);
        }

        try (var service = factory.create(config(), List.of(new ChoiceQuestion("category", "text", options), new ScoreQuestion("severity", "text", levels)))) {
            assertThat(service.toString()).doesNotContain(API_KEY);
        }
    }
}
