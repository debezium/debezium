/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.debezium.config;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;

import io.debezium.doc.FixFor;

class IncrementalSnapshotRetryValidationTest {

    private List<String> validationProblems(Field field, Configuration config) {
        final List<String> problems = new ArrayList<>();
        field.validate(config, (problemField, value, message) -> problems.add(message));
        return problems;
    }

    private List<String> validationProblems(Field field, String value) {
        return validationProblems(field, Configuration.create().with(field, value).build());
    }

    @Test
    @FixFor("dbz#1829")
    void shouldAcceptZeroPositiveAndUnlimitedRetries() {
        assertThat(validationProblems(CommonConnectorConfig.INCREMENTAL_SNAPSHOT_RETRY_MAX_RETRIES, Configuration.empty())).isEmpty();
        assertThat(validationProblems(CommonConnectorConfig.INCREMENTAL_SNAPSHOT_RETRY_MAX_RETRIES, "0")).isEmpty();
        assertThat(validationProblems(CommonConnectorConfig.INCREMENTAL_SNAPSHOT_RETRY_MAX_RETRIES, "3")).isEmpty();
        assertThat(validationProblems(CommonConnectorConfig.INCREMENTAL_SNAPSHOT_RETRY_MAX_RETRIES, "-1")).isEmpty();
    }

    @Test
    @FixFor("dbz#1829")
    void shouldRejectFewerRetriesThanUnlimited() {
        assertThat(validationProblems(CommonConnectorConfig.INCREMENTAL_SNAPSHOT_RETRY_MAX_RETRIES, "-2")).isNotEmpty();
    }

    @Test
    @FixFor("dbz#1829")
    void shouldRejectAMultiplierThatDoesNotGrowTheDelay() {
        assertThat(validationProblems(CommonConnectorConfig.INCREMENTAL_SNAPSHOT_RETRY_BACKOFF_MULTIPLIER, Configuration.empty())).isEmpty();
        assertThat(validationProblems(CommonConnectorConfig.INCREMENTAL_SNAPSHOT_RETRY_BACKOFF_MULTIPLIER, "1.5")).isEmpty();
        assertThat(validationProblems(CommonConnectorConfig.INCREMENTAL_SNAPSHOT_RETRY_BACKOFF_MULTIPLIER, "1.0")).isNotEmpty();
    }

    @Test
    @FixFor("dbz#1829")
    void shouldRejectAMaximumDelayNotGreaterThanTheInitialOne() {
        assertThat(validationProblems(CommonConnectorConfig.INCREMENTAL_SNAPSHOT_RETRY_MAX_DELAY_MS, Configuration.empty())).isEmpty();
        assertThat(validationProblems(CommonConnectorConfig.INCREMENTAL_SNAPSHOT_RETRY_MAX_DELAY_MS, Configuration.create()
                .with(CommonConnectorConfig.INCREMENTAL_SNAPSHOT_RETRY_INITIAL_DELAY_MS, 500)
                .with(CommonConnectorConfig.INCREMENTAL_SNAPSHOT_RETRY_MAX_DELAY_MS, 500)
                .build())).isNotEmpty();
    }

    @Test
    @FixFor("dbz#1829")
    void shouldHaveDefaultsThatFormAValidBackoff() {
        assertThat(validationProblems(CommonConnectorConfig.INCREMENTAL_SNAPSHOT_RETRY_INITIAL_DELAY_MS, Configuration.empty())).isEmpty();
        assertThat(CommonConnectorConfig.DEFAULT_INCREMENTAL_SNAPSHOT_RETRY_INITIAL_DELAY_MS)
                .isLessThan(CommonConnectorConfig.DEFAULT_INCREMENTAL_SNAPSHOT_RETRY_MAX_DELAY_MS);
        assertThat(CommonConnectorConfig.DEFAULT_INCREMENTAL_SNAPSHOT_RETRY_BACKOFF_MULTIPLIER).isGreaterThan(1.0);
    }
}
