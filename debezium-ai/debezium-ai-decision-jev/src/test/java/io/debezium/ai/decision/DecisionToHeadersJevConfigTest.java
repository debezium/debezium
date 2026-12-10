/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.ai.decision;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * Tests of the configuration of {@link DecisionToHeaders} with the providers of the Jev module.
 *
 * @author Jiri Pechanec
 */
public class DecisionToHeadersJevConfigTest {

    private DecisionToHeaders<SourceRecord> smt;

    @AfterEach
    public void closeSmt() {
        if (smt != null) {
            smt.close();
        }
    }

    private static Map<String, String> config() {
        final Map<String, String> config = new HashMap<>();
        config.put("decision.provider", "jev");
        config.put("state.fields", "after.name,after.description");
        config.put("questions", "emergency");
        config.put("questions.emergency.type", "yesno");
        config.put("questions.emergency.instructions", "Is it an emergency?");
        return config;
    }

    @Test
    public void shouldFailOnUnknownProviderAndListAvailableOnes() {
        final var configuration = config();
        configuration.put("decision.provider", "nothing");
        smt = new DecisionToHeaders<>();

        assertThatThrownBy(() -> smt.configure(configuration)).isInstanceOf(ConfigException.class)
                .hasMessageContaining("nothing").hasMessageContaining("jev").hasMessageContaining("kev");
    }

    @Test
    public void shouldFailWithoutJevApiKey() {
        final var configuration = config();
        smt = new DecisionToHeaders<>();

        assertThatThrownBy(() -> smt.configure(configuration)).isInstanceOf(ConfigException.class).hasMessageContaining("jev.api.key");
    }

    @Test
    public void shouldExposeProviderConfiguration() {
        smt = new DecisionToHeaders<>();

        assertThat(smt.config().names()).contains("jev.api.key", "jev.base.url");
        final List<String> fieldNames = smt.getConfigFields().allFieldNames().stream().toList();
        assertThat(fieldNames).contains("jev.api.key", "jev.model");
    }
}
