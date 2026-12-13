/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.pipeline.signal.actions;

import java.util.List;
import java.util.Optional;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.document.Document;
import io.debezium.pipeline.spi.Partition;

/**
 * @author Chris Cranford
 */
public abstract class AbstractSnapshotSignal<P extends Partition> implements SignalAction<P> {

    private static final Logger LOGGER = LoggerFactory.getLogger(AbstractSnapshotSignal.class);
    protected static final String FIELD_DATA_COLLECTIONS = "data-collections";
    protected static final String FIELD_DATA_COLLECTION = "data-collection";
    protected static final String FIELD_TYPE = "type";
    @Deprecated
    protected static final String FIELD_ADDITIONAL_CONDITION = "additional-condition";
    protected static final String FIELD_ADDITIONAL_CONDITIONS = "additional-conditions";
    protected static final String FIELD_SURROGATE_KEY = "surrogate-key";
    protected static final String FIELD_FILTER = "filter";

    public enum SnapshotType {
        INCREMENTAL,
        BLOCKING
    }

    /**
     * Result of parsing the {@code data-collections} field of a snapshot signal.
     *
     * @param valid whether the signal can be acted upon; {@code false} when the field is present but malformed
     *            (for example a non-string element), so the signal must be skipped
     * @param collections the parsed collections, or {@code null} when the field is missing or empty
     */
    public record DataCollections(boolean valid, List<String> collections) {
    }

    public static SnapshotType getSnapshotType(Document data) {

        final String typeStr = Optional.ofNullable(data.getString(FIELD_TYPE)).orElse(SnapshotType.INCREMENTAL.toString());
        try {
            return SnapshotType.valueOf(typeStr.toUpperCase());
        }
        catch (IllegalArgumentException e) {
            LOGGER.warn("Detected an unexpected snapshot type '{}'. Signal will be skipped.", typeStr);
            return null;
        }
    }

    @Override
    public boolean isSynchronous() {
        return true;
    }

    @Override
    public boolean deferSourceChannelSignals() {
        return false;
    }

}
