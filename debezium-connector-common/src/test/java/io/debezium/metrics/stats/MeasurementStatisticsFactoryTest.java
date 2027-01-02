/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.metrics.stats;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Optional;

import org.junit.jupiter.api.Test;

import io.debezium.config.CommonConnectorConfig;
import io.debezium.config.Configuration;
import io.debezium.config.EnumeratedValue;
import io.debezium.connector.SourceInfoStructMaker;
import io.debezium.doc.FixFor;
import io.debezium.metrics.event.LagBehindSourceEvent;

/**
 * Unit tests for {@link MeasurementStatisticsFactory}.
 */
public class MeasurementStatisticsFactoryTest {

    @Test
    @FixFor("debezium/dbz#3298")
    public void shouldCreateEnabledStatisticsByDefault() {
        final var statistics = MeasurementStatisticsFactory.<LagBehindSourceEvent> createStatistics(new TestConnectorConfig(Configuration.empty()));

        assertThat(statistics.isEnabled()).isTrue();
    }

    @Test
    @FixFor("debezium/dbz#3298")
    public void shouldCreateDisabledStatisticsWhenStatisticsMetricsDisabled() {
        final var config = Configuration.create().with(CommonConnectorConfig.STATISTICS_METRICS_ENABLED, false).build();

        final var statistics = MeasurementStatisticsFactory.<LagBehindSourceEvent> createStatistics(new TestConnectorConfig(config));

        assertThat(statistics.isEnabled()).isFalse();
    }

    private static final class TestConnectorConfig extends CommonConnectorConfig {

        TestConnectorConfig(Configuration config) {
            super(config, 0);
        }

        @Override
        public String getContextName() {
            return "test";
        }

        @Override
        public String getConnectorName() {
            return "test";
        }

        @Override
        public EnumeratedValue getSnapshotMode() {
            return null;
        }

        @Override
        public Optional<EnumeratedValue> getSnapshotLockingMode() {
            return Optional.empty();
        }

        @Override
        protected SourceInfoStructMaker<?> getSourceInfoStructMaker(Version version) {
            return null;
        }
    }
}
