/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.metrics.stats;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import org.junit.jupiter.api.Test;

import io.debezium.doc.FixFor;
import io.debezium.metrics.event.LagBehindSourceEvent;

/**
 * Unit tests for {@link MeasurementCollector}.
 */
public class MeasurementCollectorTest {

    @Test
    @FixFor("debezium/dbz#3298")
    public void shouldUpdateMeasurementOnCallingThread() {
        final var measurement = new RecordingMeasurement();
        final var collector = new MeasurementCollector<LagBehindSourceEvent>();
        collector.addMeasurement(LagBehindSourceEvent.class, measurement);

        collector.accept(new LagBehindSourceEvent(10L));

        assertThat(measurement.threads).containsExactly(Thread.currentThread());
        assertThat(measurement.values).containsExactly(10L);
    }

    @Test
    @FixFor("debezium/dbz#3298")
    public void shouldIgnoreEventWithoutMeasurement() {
        final var collector = new MeasurementCollector<LagBehindSourceEvent>();

        assertThatCode(() -> collector.accept(new LagBehindSourceEvent(1L))).doesNotThrowAnyException();
    }

    @Test
    @FixFor("debezium/dbz#3298")
    public void shouldNotPropagateMeasurementFailure() {
        final var measurement = new RecordingMeasurement() {
            @Override
            public void accept(LagBehindSourceEvent event) {
                if (event.getValue() == 1L) {
                    throw new IllegalStateException("measurement failure");
                }
                super.accept(event);
            }
        };
        final var collector = new MeasurementCollector<LagBehindSourceEvent>();
        collector.addMeasurement(LagBehindSourceEvent.class, measurement);

        assertThatCode(() -> collector.accept(new LagBehindSourceEvent(1L))).doesNotThrowAnyException();
        collector.accept(new LagBehindSourceEvent(2L));

        assertThat(measurement.values).containsExactly(2L);
    }

    private static class RecordingMeasurement implements Measurement<LagBehindSourceEvent> {
        final List<Thread> threads = new CopyOnWriteArrayList<>();
        final List<Long> values = new CopyOnWriteArrayList<>();

        @Override
        public void accept(LagBehindSourceEvent event) {
            threads.add(Thread.currentThread());
            values.add(event.getValue());
        }
    }
}
