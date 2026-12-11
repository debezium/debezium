/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.ai.decision.metadata;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

import io.debezium.config.Field;

/**
 * Tests that {@link DecisionMetadataProvider} exposes the options of the providers of this module.
 *
 * @author Jiri Pechanec
 */
public class DecisionMetadataProviderJevTest {

    @Test
    public void shouldExposeProviderFields() {
        final var metadata = new DecisionMetadataProvider().getConnectorMetadata().get(0);

        assertThat(metadata.getConfigDefinition().all())
                .extracting(Field::name)
                .contains("decision.provider", "jev.api.key", "jev.base.url");
    }
}
