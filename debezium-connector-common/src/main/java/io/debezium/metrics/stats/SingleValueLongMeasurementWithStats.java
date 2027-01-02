/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.metrics.stats;

import io.debezium.annotation.ThreadSafe;
import io.debezium.metrics.event.SingleValueEvent;

/**
 * {@link SingleValueMeasurement} of {@link Long} type, which provides support of more advanced statistics like quantiles.
 *
 * @author vjuranek
 */
@ThreadSafe
public abstract class SingleValueLongMeasurementWithStats<T extends SingleValueEvent<Long>> extends SingleValueLongMeasurement<T>
        implements MeasurementStatistics<T, Long> {

    private final MeasurementStatistics<T, Long> statistics;
    private final boolean statisticsEnabled;

    public SingleValueLongMeasurementWithStats(MeasurementStatistics<T, Long> statistics) {
        this.statistics = statistics;
        this.statisticsEnabled = statistics.isEnabled();
    }

    @Override
    public boolean isEnabled() {
        return statisticsEnabled;
    }

    @Override
    public synchronized Double getValueAtQuantile(double quantile) {
        return statisticsEnabled ? statistics.getValueAtQuantile(quantile) : null;
    }

    @Override
    public synchronized void accept(T event) {
        super.accept(event);
        if (statisticsEnabled) {
            statistics.accept(event);
        }
    }

    @Override
    public synchronized void reset() {
        super.reset();
        if (statisticsEnabled) {
            statistics.reset();
        }
    }
}
