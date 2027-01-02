/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.metrics.stats;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

import io.debezium.doc.FixFor;
import io.debezium.metrics.event.LagBehindSourceEvent;

/**
 * Unit tests for {@link SingleValueLongMeasurement}.
 */
public class SingleValueLongMeasurementTest {

    @Test
    @FixFor("debezium/dbz#3423")
    public void shouldReportNegativeMaximumAfterReset() {
        final var measurement = new SingleValueLongMeasurement<LagBehindSourceEvent>() {
        };
        measurement.accept(new LagBehindSourceEvent(5L));

        measurement.reset();
        measurement.accept(new LagBehindSourceEvent(-10L));
        measurement.accept(new LagBehindSourceEvent(-3L));

        assertThat(measurement.getMinValue()).isEqualTo(-10L);
        assertThat(measurement.getMaxValue()).isEqualTo(-3L);
        assertThat(measurement.getLastValue()).isEqualTo(-3L);
    }

    @Test
    @FixFor("debezium/dbz#3423")
    public void shouldReportNoValuesAfterReset() {
        final var measurement = new SingleValueLongMeasurement<LagBehindSourceEvent>() {
        };
        measurement.accept(new LagBehindSourceEvent(5L));

        measurement.reset();

        assertThat(measurement.getMinValue()).isNull();
        assertThat(measurement.getMaxValue()).isNull();
        assertThat(measurement.getLastValue()).isNull();
        assertThat(measurement.getAverageValue()).isNull();
        assertThat(measurement.getSum()).isNull();
    }
}
