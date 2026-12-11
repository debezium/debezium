/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.ai.decision.google;

import java.time.Duration;
import java.util.List;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigException;

import io.debezium.ai.decision.api.DecisionService;
import io.debezium.ai.decision.api.Question;
import io.debezium.ai.decision.http.HttpDecisionService;
import io.debezium.ai.decision.spi.DecisionServiceFactory;
import io.debezium.config.Configuration;
import io.debezium.config.Field;

/**
 * Provider of the Google Decisions API.
 *
 * @author Jiri Pechanec
 */
public class GoogleDecisionServiceFactory implements DecisionServiceFactory {

    static final String NAME = "google";
    static final String DISPLAY_NAME = "Google";
    static final String DEFAULT_BASE_URL = "https://generativelanguage.googleapis.com";
    static final String DEFAULT_MODEL = "gemini-decision-1";
    static final int MAX_SCORE_LEVELS = 255;

    private static final String PREFIX = NAME + ".";

    private static final Field API_KEY = Field.create(PREFIX + "api.key")
            .withDisplayName(DISPLAY_NAME + " API key.")
            .withType(ConfigDef.Type.PASSWORD)
            .withWidth(ConfigDef.Width.SHORT)
            .withImportance(ConfigDef.Importance.HIGH)
            .withDescription("API key required by the " + DISPLAY_NAME + " Decisions API.");
    private static final Field BASE_URL = Field.create(PREFIX + "base.url")
            .withDisplayName(DISPLAY_NAME + " base URL.")
            .withType(ConfigDef.Type.STRING)
            .withWidth(ConfigDef.Width.SHORT)
            .withImportance(ConfigDef.Importance.LOW)
            .withDefault(DEFAULT_BASE_URL)
            .withDescription(
                    "Base URL of the " + DISPLAY_NAME + " Decisions API, only the 'http' and 'https' schemes are allowed (defaults to " + DEFAULT_BASE_URL + ").");
    private static final Field MODEL = Field.create(PREFIX + "model")
            .withDisplayName(DISPLAY_NAME + " model.")
            .withType(ConfigDef.Type.STRING)
            .withWidth(ConfigDef.Width.SHORT)
            .withImportance(ConfigDef.Importance.MEDIUM)
            .withDefault(DEFAULT_MODEL)
            .withDescription("Model used for the decisions (defaults to " + DEFAULT_MODEL + ").");
    private static final Field REQUEST_TIMEOUT_MS = Field.create(PREFIX + "request.timeout.ms")
            .withDisplayName(DISPLAY_NAME + " request timeout.")
            .withType(ConfigDef.Type.INT)
            .withWidth(ConfigDef.Width.SHORT)
            .withImportance(ConfigDef.Importance.MEDIUM)
            .withDefault(10_000)
            .withDescription("Milliseconds to wait for a single attempt of the " + DISPLAY_NAME + " API call (defaults to 10000).")
            .withValidation(Field::isPositiveInteger);
    private static final Field CONNECT_TIMEOUT_MS = Field.create(PREFIX + "connect.timeout.ms")
            .withDisplayName(DISPLAY_NAME + " connect timeout.")
            .withType(ConfigDef.Type.INT)
            .withWidth(ConfigDef.Width.SHORT)
            .withImportance(ConfigDef.Importance.LOW)
            .withDefault(5_000)
            .withDescription("Milliseconds to wait for the connection to the " + DISPLAY_NAME + " API to be established (defaults to 5000).")
            .withValidation(Field::isPositiveInteger);
    private static final Field RETRY_MAX_ATTEMPTS = Field.create(PREFIX + "retry.max.attempts")
            .withDisplayName(DISPLAY_NAME + " maximum attempts.")
            .withType(ConfigDef.Type.INT)
            .withWidth(ConfigDef.Width.SHORT)
            .withImportance(ConfigDef.Importance.MEDIUM)
            .withDefault(3)
            .withDescription("Total number of attempts of a " + DISPLAY_NAME + " API call including the first one (defaults to 3).")
            .withValidation(Field::isPositiveInteger);
    private static final Field RETRY_INITIAL_DELAY_MS = Field.create(PREFIX + "retry.initial.delay.ms")
            .withDisplayName(DISPLAY_NAME + " initial retry delay.")
            .withType(ConfigDef.Type.INT)
            .withWidth(ConfigDef.Width.SHORT)
            .withImportance(ConfigDef.Importance.LOW)
            .withDefault(500)
            .withDescription("Milliseconds to wait before the first retry, doubled for every further retry (defaults to 500).")
            .withValidation(Field::isNonNegativeInteger);
    private static final Field RETRY_MAX_DELAY_MS = Field.create(PREFIX + "retry.max.delay.ms")
            .withDisplayName(DISPLAY_NAME + " maximum retry delay.")
            .withType(ConfigDef.Type.INT)
            .withWidth(ConfigDef.Width.SHORT)
            .withImportance(ConfigDef.Importance.LOW)
            .withDefault(10_000)
            .withDescription("Upper bound in milliseconds of the delay between two attempts (defaults to 10000).")
            .withValidation(Field::isNonNegativeInteger);

    // Required fields are checked only for the selected provider.
    private static final Field.Set FIELDS = Field.setOf(API_KEY, BASE_URL, MODEL, REQUEST_TIMEOUT_MS, CONNECT_TIMEOUT_MS, RETRY_MAX_ATTEMPTS,
            RETRY_INITIAL_DELAY_MS, RETRY_MAX_DELAY_MS);

    @Override
    public String name() {
        return NAME;
    }

    @Override
    public Field.Set getConfigFields() {
        return FIELDS;
    }

    @Override
    public void validateConfiguration(final Configuration config) {
        settings(config);
    }

    @Override
    public DecisionService create(final Configuration config, final List<Question> questions) {
        final var settings = settings(config);
        for (final var question : questions) {
            final var violation = GoogleRequestMapper.limitViolation(question, DISPLAY_NAME, settings.maxScoreLevels());
            if (violation != null) {
                throw new ConfigException(violation);
            }
        }
        return new HttpDecisionService(settings.toHttpSettings(),
                new GoogleRequestMapper(settings.model(), settings.provider(), settings.maxScoreLevels()),
                new GoogleResponseParser(settings.model()),
                new GoogleExchangeCustomizer(settings.apiKey()));
    }

    GoogleSettings settings(final Configuration config) {
        final var key = config.getString(API_KEY);
        if (key == null || key.isBlank()) {
            throw new ConfigException("'" + API_KEY.name() + "' must be set to non-empty value.");
        }
        final var model = config.getString(MODEL);
        if (model == null || model.isBlank()) {
            throw new ConfigException("'" + MODEL.name() + "' must be set to non-empty value.");
        }
        return new GoogleSettings(DISPLAY_NAME, key, GoogleSettings.endpoint(config.getString(BASE_URL), BASE_URL.name()), model, MAX_SCORE_LEVELS,
                Duration.ofMillis(atLeast(config, REQUEST_TIMEOUT_MS, 1)),
                Duration.ofMillis(atLeast(config, CONNECT_TIMEOUT_MS, 1)),
                atLeast(config, RETRY_MAX_ATTEMPTS, 1),
                Duration.ofMillis(atLeast(config, RETRY_INITIAL_DELAY_MS, 0)),
                Duration.ofMillis(atLeast(config, RETRY_MAX_DELAY_MS, 0)));
    }

    private static int atLeast(final Configuration config, final Field field, final int min) {
        final int value;
        try {
            // Configuration.getInteger() falls back to the default for unparsable values.
            value = Integer.parseInt(config.getString(field).trim());
        }
        catch (NumberFormatException e) {
            throw new ConfigException("'" + field.name() + "' must be an integer.");
        }
        if (value < min) {
            throw new ConfigException("'" + field.name() + "' must be an integer of at least " + min + ".");
        }
        return value;
    }
}
