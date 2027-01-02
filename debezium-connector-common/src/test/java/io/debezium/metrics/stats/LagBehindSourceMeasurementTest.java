/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.metrics.stats;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.withinPercentage;

import org.junit.jupiter.api.Test;

import io.debezium.doc.FixFor;
import io.debezium.metrics.event.LagBehindSourceEvent;

/**
 * Unit tests for {@link LagBehindSourceMeasurement} with enabled and disabled statistics.
 */
public class LagBehindSourceMeasurementTest {

    @Test
    @FixFor("debezium/dbz#3298")
    public void shouldNotTouchDisabledStatistics() {
        final var statistics = new CountingStatistics();
        final var measurement = new LagBehindSourceMeasurement(statistics);

        measurement.accept(new LagBehindSourceEvent(10L));
        measurement.accept(new LagBehindSourceEvent(30L));

        assertThat(measurement.isEnabled()).isFalse();
        assertThat(measurement.getLastValue()).isEqualTo(30L);
        assertThat(measurement.getMinValue()).isEqualTo(10L);
        assertThat(measurement.getMaxValue()).isEqualTo(30L);
        assertThat(measurement.getAverageValue()).isEqualTo(20.0);
        assertThat(measurement.getValueAtP50()).isNull();
        assertThat(measurement.getValueAtP95()).isNull();
        assertThat(measurement.getValueAtP99()).isNull();

        measurement.reset();

        assertThat(statistics.accepted).isZero();
        assertThat(statistics.resets).isZero();
        assertThat(statistics.queries).isZero();
    }

    @Test
    @FixFor("debezium/dbz#3298")
    public void shouldKeepQuantilesWhenEnabled() {
        final var measurement = new LagBehindSourceMeasurement(new LongDDSketchStatistics<>());

        for (long lag = 1; lag <= 100; lag++) {
            measurement.accept(new LagBehindSourceEvent(lag));
        }

        assertThat(measurement.isEnabled()).isTrue();
        assertThat(measurement.getValueAtP50()).isCloseTo(50.0, withinPercentage(1));
        assertThat(measurement.getValueAtP99()).isCloseTo(99.0, withinPercentage(1));

        measurement.reset();

        assertThat(measurement.getValueAtP50()).isNull();
        assertThat(measurement.getLastValue()).isNull();
    }

    @Test
    @FixFor("debezium/dbz#3298")
    public void shouldAcceptNegativeLag() {
        final var measurement = new LagBehindSourceMeasurement(new LongDDSketchStatistics<>());

        measurement.accept(new LagBehindSourceEvent(-5L));
        measurement.accept(new LagBehindSourceEvent(5L));

        assertThat(measurement.getMinValue()).isEqualTo(-5L);
        assertThat(measurement.getMaxValue()).isEqualTo(5L);
        assertThat(measurement.getValueAtP50()).isNotNull();
    }

    private static class CountingStatistics implements MeasurementStatistics<LagBehindSourceEvent, Long> {
        int accepted;
        int resets;
        int queries;

        @Override
        public boolean isEnabled() {
            return false;
        }

        @Override
        public void accept(LagBehindSourceEvent event) {
            accepted++;
        }

        @Override
        public void reset() {
            resets++;
        }

        @Override
        public Double getValueAtQuantile(double quantile) {
            queries++;
            return null;
        }
    }
}
