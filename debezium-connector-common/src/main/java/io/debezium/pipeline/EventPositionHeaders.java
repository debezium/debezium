/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.pipeline;

import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;

import org.apache.kafka.connect.header.ConnectHeaders;

import io.debezium.connector.common.DebeziumHeaders;
import io.debezium.pipeline.spi.OffsetContext;

/**
 * Adds to the streaming change events the {@link DebeziumHeaders#DEBEZIUM_EVENT_POSITION_HEADER} header, with the position the
 * connector tells for the event ({@link OffsetContext#getEventPosition()}).
 * <p>
 * The value is {@code 1|<source partition>|<connector position>}, where {@code 1} is the version of the format and the source
 * partition is written with its keys sorted. The connector can send several records for one position: a delete and its
 * tombstone, or the delete and the create of an update that changes the key. The connector sends them again together after a
 * restart, so the second of them gets {@code #1} appended to the value, the third {@code #2}, and so on.
 * <p>
 * Not thread-safe: the dispatcher uses one instance for the streaming events, which are sent one at a time.
 */
final class EventPositionHeaders {

    static final String FORMAT_VERSION = "1";

    private String lastPosition;
    private int sameAsLast;

    /**
     * @return {@code headers} with the position of the record that {@code offset} describes added, a copy if a position was
     *         added, or {@code headers} itself if the connector does not tell a position
     */
    ConnectHeaders addTo(ConnectHeaders headers, Map<String, ?> sourcePartition, OffsetContext offset) {
        final Optional<String> position = offset.getEventPosition();
        if (position.isEmpty()) {
            lastPosition = null;
            return headers;
        }
        final String value = next(FORMAT_VERSION + "|" + (sourcePartition == null ? "{}" : new TreeMap<>(sourcePartition)) + "|" + position.get());
        final ConnectHeaders withPosition = new ConnectHeaders(headers);
        withPosition.remove(DebeziumHeaders.DEBEZIUM_EVENT_POSITION_HEADER);
        withPosition.addString(DebeziumHeaders.DEBEZIUM_EVENT_POSITION_HEADER, value);
        return withPosition;
    }

    private String next(String position) {
        if (position.equals(lastPosition)) {
            sameAsLast++;
            return position + "#" + sameAsLast;
        }
        lastPosition = position;
        sameAsLast = 0;
        return position;
    }
}
