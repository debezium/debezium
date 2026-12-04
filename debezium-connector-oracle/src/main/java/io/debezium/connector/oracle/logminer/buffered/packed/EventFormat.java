/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.buffered.packed;

/**
 * How a connector stores the events of one buffered transaction in a {@link PackedTransaction}. The format
 * keeps, indexed by the event's position, whatever fields the connector reads while the transaction is open,
 * typically in primitive arrays, and encodes everything else the event carries into a payload, which the
 * packed transaction writes into its chunks.
 * <p>
 * Positions are assigned in append order starting at {@code 0}, and an event's position never changes; a
 * {@link #truncateTo truncation} only drops the latest positions, which are then assigned again.
 *
 * @param <E> the event type
 *
 * @author Chris Cranford
 */
public interface EventFormat<E> {

    /**
     * Keeps the fields of the event at the next position and encodes the rest of it into {@link #buffer()}.
     *
     * @param event the event, never {@code null}
     * @return the number of payload bytes written at the start of {@link #buffer()}
     */
    int append(E event);

    /**
     * @return the buffer the last {@link #append} encoded the payload into; valid until the next call
     */
    byte[] buffer();

    /**
     * Rebuilds an event from the fields kept for its position and its payload.
     *
     * @param position the event's position
     * @param payload an array that holds the event's payload
     * @param offset the offset of the payload in the array
     * @param length the length of the payload
     * @return the event, never {@code null}
     */
    E read(int position, byte[] payload, int offset, int length);

    /**
     * Drops every position from {@code count} on, so that the next {@link #append} is given position {@code count}.
     *
     * @param count the number of positions to keep, not more than the number of positions
     */
    void truncateTo(int count);
}
