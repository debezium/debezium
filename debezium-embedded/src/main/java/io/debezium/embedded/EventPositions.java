/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.embedded;

import java.util.Optional;

import org.apache.kafka.connect.connector.ConnectRecord;
import org.apache.kafka.connect.header.Header;

import io.debezium.connector.common.DebeziumHeaders;
import io.debezium.engine.ChangeEvent;

/**
 * Reads the position of a change event in the source, see {@link ChangeEvent#eventPosition()}, for the consumers that receive
 * the {@link ConnectRecord}s themselves.
 */
public final class EventPositions {

    private EventPositions() {
    }

    /**
     * @return the position in the {@link DebeziumHeaders#DEBEZIUM_EVENT_POSITION_HEADER} header of {@code record}, or empty if
     *         it has none
     */
    public static Optional<String> of(ConnectRecord<?> record) {
        if (record == null) {
            return Optional.empty();
        }
        final Header header = record.headers().lastWithName(DebeziumHeaders.DEBEZIUM_EVENT_POSITION_HEADER);
        return header == null || header.value() == null ? Optional.empty() : Optional.of(header.value().toString());
    }
}
