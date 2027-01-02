/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.metrics.stats;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.DebeziumException;
import io.debezium.metrics.event.MeasurementEvent;

/**
 * Single point for submitting all kind of measurements.
 * Measurements are updated synchronously on the calling thread, so the registered measurements must be thread-safe and cheap to update.
 *
 * @author vjuranek
 */
public class MeasurementCollector<T extends MeasurementEvent> implements Consumer<T> {
    private static final Logger LOGGER = LoggerFactory.getLogger(MeasurementCollector.class);

    private final Map<Class<T>, Measurement<T>> measurements = new ConcurrentHashMap<>();

    @Override
    public void accept(T measurementEvent) {
        Measurement<T> measurement = measurements.get(measurementEvent.getClass());
        if (measurement != null) {
            try {
                measurement.accept(measurementEvent);
            }
            catch (Exception e) {
                LOGGER.warn("Failed to add measurement value for measurement event {}", measurementEvent, e);
            }
        }
    }

    public void addMeasurement(Class<T> clazz, Measurement<T> measurement) {
        if (measurements.containsKey(clazz)) {
            throw new DebeziumException("Duplicate measurement event for measurement class " + clazz.getName());
        }
        measurements.put(clazz, measurement);
    }
}
