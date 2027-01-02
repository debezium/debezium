/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.metrics.stats;

import io.debezium.annotation.ThreadSafe;
import io.debezium.metrics.event.SingleValueEvent;

/**
 * {@link SingleValueMeasurement} whole measured variable type is {@link Long} type
 *
 * @author vjuranek
 */
@ThreadSafe
public abstract class SingleValueLongMeasurement<T extends SingleValueEvent<Long>> implements SingleValueMeasurement<T, Long> {

    private long minValue = Long.MAX_VALUE;
    private long maxValue = Long.MIN_VALUE;
    private long lastValue = 0L;
    private long count = 0L;
    private long sum = 0L;

    @Override
    public synchronized void accept(T event) {
        final long value = event.getValue();
        lastValue = value;
        count++;
        sum += value;

        if (minValue > value) {
            minValue = value;
        }

        if (maxValue < value) {
            maxValue = value;
        }
    }

    @Override
    public synchronized void reset() {
        minValue = Long.MAX_VALUE;
        maxValue = Long.MIN_VALUE;
        lastValue = 0L;
        count = 0L;
        sum = 0L;
    }

    @Override
    public synchronized Long getLastValue() {
        return count == 0L ? null : lastValue;
    }

    @Override
    public synchronized Long getMinValue() {
        return count == 0L ? null : minValue;
    }

    @Override
    public synchronized Long getMaxValue() {
        return count == 0L ? null : maxValue;
    }

    @Override
    public synchronized Long getSum() {
        return count == 0L ? null : sum;
    }

    @Override
    public synchronized Double getAverageValue() {
        return count == 0L ? null : (double) sum / count;
    }
}
