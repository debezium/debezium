/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.buffered;

import java.time.Instant;
import java.util.Objects;

import io.debezium.connector.oracle.Scn;
import io.debezium.connector.oracle.logminer.events.LogMinerEvent;
import io.debezium.connector.oracle.logminer.events.LogMinerEventRow;

/**
 * An Oracle transaction buffered by the connector. Every buffer type keeps its transactions on the heap,
 * and only the events of a transaction are stored by the buffer.
 *
 * @author Chris Cranford
 */
public class Transaction {

    private static final String UNKNOWN = "UNKNOWN";

    private final String transactionId;
    private final Scn startScn;
    private final Instant changeTime;
    private final String userName;
    private final Integer redoThreadId;
    private final String clientId;

    private int numberOfEvents;

    // The state at the start of the mining pass that last marked the transaction, which a discarded pass restores
    private int batch;
    private int numberOfEventsAtBatchStart;
    private int eventCountAtBatchStart;
    private LogMinerEvent lastEnqueuedEventAtBatchStart;

    public Transaction(String transactionId, Scn startScn, Instant changeTime, String userName, Integer redoThreadId, String clientId) {
        this.transactionId = transactionId;
        this.startScn = startScn;
        this.changeTime = changeTime;
        this.userName = !UNKNOWN.equalsIgnoreCase(userName) ? userName : null;
        this.redoThreadId = redoThreadId;
        this.clientId = clientId;
    }

    /**
     * Creates the transaction that a {@code START} or first data row begins.
     *
     * @param row the row, should not be {@code null}
     */
    public Transaction(LogMinerEventRow row) {
        this(row.getTransactionId(), row.getScn(), row.getChangeTime(), row.getUserName(), row.getThread(), row.getClientId());
    }

    /**
     * Get the transaction identifier
     *
     * @return the transaction unique identifier, never {@code null}
     */
    public String getTransactionId() {
        return transactionId;
    }

    /**
     * Get the system change number of when the transaction started
     *
     * @return the system change number, never {@code null}
     */
    public Scn getStartScn() {
        return startScn;
    }

    /**
     * Get the time when the transaction started
     *
     * @return the timestamp of the transaction, never {@code null}
     */
    public Instant getChangeTime() {
        return changeTime;
    }

    /**
     * Get the username associated with the transaction
     *
     * @return the username, may be {@code null}
     */
    public String getUserName() {
        return userName;
    }

    /**
     * Get the client id associated with the transaction
     *
     * @return the client id, may be {@code null}
     */
    public String getClientId() {
        return clientId;
    }

    /**
     * Get the number of events participating in the transaction.
     *
     * @return the number of transaction events
     */
    public int getNumberOfEvents() {
        return numberOfEvents;
    }

    /**
     * Return the id of an event based on its index.
     *
     * @param index the index of the event
     * @return the event id
     */
    public String getEventId(int index) {
        if (index < 0 || index >= numberOfEvents) {
            throw new IndexOutOfBoundsException("Index " + index + "outside the transaction " + transactionId + " event list bounds");
        }
        return transactionId + "-" + index;
    }

    /**
     * Helper method to get the next event identifier for the transaction.
     *
     * @return the next event identifier
     */
    public int getNextEventId() {
        return numberOfEvents++;
    }

    /**
     * Get the redo thread that the transaction participated on.
     *
     * @return the redo thread number
     */
    public int getRedoThreadId() {
        return redoThreadId == null ? -1 : redoThreadId;
    }

    /**
     * Helper method that resets the event identifier back to {@code 0}.
     * <p>
     * This should be called when a transaction {@code START} event is detected in the event stream.
     * This is required when LOB support is enabled to facilitate the re-mining of existing events.
     */
    public void start() {
        numberOfEvents = 0;
    }

    /**
     * Remembers the transaction's state at the start of a mining pass, which a discarded pass restores.
     *
     * @param batch the number of the mining pass, never {@code 0}
     * @param eventCount the number of events the cache holds for the transaction
     * @param lastEnqueuedEvent the event last enqueued for the transaction, or {@code null} if there is none
     */
    void markBatchStart(int batch, int eventCount, LogMinerEvent lastEnqueuedEvent) {
        this.batch = batch;
        this.numberOfEventsAtBatchStart = numberOfEvents;
        this.eventCountAtBatchStart = eventCount;
        this.lastEnqueuedEventAtBatchStart = lastEnqueuedEvent;
    }

    /**
     * @return whether the given mining pass marked the transaction, which it did not when the pass added it
     */
    boolean isMarkedByBatch(int batch) {
        return this.batch == batch;
    }

    /**
     * @return the number of events the cache held for the transaction at the start of the mining pass
     */
    int getEventCountAtBatchStart() {
        return eventCountAtBatchStart;
    }

    /**
     * @return the event last enqueued for the transaction at the start of the mining pass, or {@code null}
     */
    LogMinerEvent getLastEnqueuedEventAtBatchStart() {
        return lastEnqueuedEventAtBatchStart;
    }

    /**
     * Rewinds the event identifier to its value at the start of the mining pass. This is called when the pass is
     * discarded and the same range is mined again, so that its rows are given the positions they had. The identifier
     * is not necessarily the number of events: a transaction that is re-read starts the pass from {@code 0} and
     * matches the rows it already holds by position.
     */
    void rewindToBatchStart() {
        numberOfEvents = numberOfEventsAtBatchStart;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        final Transaction that = (Transaction) o;
        return Objects.equals(transactionId, that.transactionId);
    }

    @Override
    public int hashCode() {
        return Objects.hash(transactionId);
    }

    @Override
    public String toString() {
        return "Transaction{" +
                "transactionId='" + transactionId + '\'' +
                ", startScn=" + startScn +
                ", changeTime=" + changeTime +
                ", userName='" + userName + '\'' +
                ", clientId='" + clientId + '\'' +
                ", numberOfEvents=" + numberOfEvents +
                '}';
    }
}
