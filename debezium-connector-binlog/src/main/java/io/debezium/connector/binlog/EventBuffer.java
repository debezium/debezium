/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.binlog;

import java.util.Queue;
import java.util.concurrent.ArrayBlockingQueue;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.github.shyiko.mysql.binlog.event.Event;
import com.github.shyiko.mysql.binlog.event.EventType;
import com.github.shyiko.mysql.binlog.event.MariadbGtidEventData;
import com.github.shyiko.mysql.binlog.event.QueryEventData;

import io.debezium.connector.binlog.BinlogStreamingChangeEventSource.BinlogPosition;
import io.debezium.pipeline.source.spi.ChangeEventSource.ChangeEventSourceContext;

/**
 * This class represents a look-ahead buffer that allows Debezium to accumulate binlog events and decide
 * if the last event in transaction is either {@code ROLLBACK} or {@code COMMIT}. The incoming events are either
 * supposed to be in transaction or out-of-transaction. When out-of-transaction they are sent directly into
 * the destination handler. When in transaction the event goes through the buffering.
 * <p>
 * The reason for the buffering is that the binlog contains rolled back transactions in some cases. E.g. that's
 * the case when a temporary table is dropped (see DBZ-390). For rolled back transactions we may not propagate
 * any of the contained events, hence the buffering is applied.
 * <p>
 * The transaction start is identified by a {@code BEGIN} event. Transaction is ended either by {@code COMMIT}
 * event or by {@code XID} an event.
 * <p>
 * If there are more events that can fit to the buffer then:
 * <ul>
 *     <li>Buffer is emptied</li>
 *     <li>At the commit event, binlog position is rewound to the start of the transaction and all its events are sent to the final handler</li>
 * </ul>
 * A connector that reads by GTID and has no GTID yet cannot read its very first transaction again. If that one does not fit, it is sent before its end.
 *
 * @author Jiri Pechanec
 * @author Chris Cranford
 */
public class EventBuffer<T extends BinlogStreamingChangeEventSource<P, O>, P extends BinlogPartition, O extends BinlogOffsetContext> {

    private static final Logger LOGGER = LoggerFactory.getLogger(EventBuffer.class);

    private final int capacity;
    private final Queue<Event> buffer;
    private final T streamingChangeEventSource;
    private final ChangeEventSourceContext changeEventSourceContext;
    private boolean txStarted = false;

    /**
     * Contains the position of the first event of the transaction.
     */
    private BinlogPosition transactionPosition;

    /**
     * Contains the GTID set that the client had before the transaction, empty if it had no GTID yet, null if it reads by position.
     */
    private String gtidSetBeforeTransaction;

    /**
     * Contains the id of the connection on which the transaction started.
     */
    private long transactionConnectionId;

    /**
     * Contains the position to read the transaction again from, if it has not fit into the buffer.
     */
    private BinlogPosition largeTxNotBufferedPosition;

    /**
     * Whether the transaction has not fit into the buffer and cannot be read again. Then its events are sent before its end.
     */
    private boolean txSentBeforeEnd = false;

    /**
     * Whether the transaction is read again into the buffer. That is so when the connection has broken inside it. The server sends it again then, and it can
     * still be rolled back.
     */
    private boolean txBufferedAgain = false;

    /**
     * Contains the position that the connector went back from, as long as it reads the transaction again.
     */
    private BinlogPosition forwardTillPosition;

    public EventBuffer(int capacity, T streamingChangeEventSource, ChangeEventSourceContext changeEventSourceContext) {
        this.capacity = capacity;
        this.buffer = new ArrayBlockingQueue<>(capacity);
        this.streamingChangeEventSource = streamingChangeEventSource;
        this.changeEventSourceContext = changeEventSourceContext;
    }

    /**
     * An entry point to the buffer that should be used by the streaming change event source to push events.
     *
     * @param partition the partition to which the events belong
     * @param offsetContext the offset context
     * @param event event to be stored in the buffer
     */
    public void add(P partition, O offsetContext, Event event) {
        if (event == null) {
            return;
        }

        // we're reprocessing the events of a TX that has not fit into the buffer; in this
        // case there's nothing to do besides directly emitting the events. Only a ROLLBACK
        // of another TX is not emitted, because the final handler would fail
        if (isReplayingEventsBeyondBufferCapacity() && !isQuery(event, "ROLLBACK")) {
            if (txBufferedAgain || isCommit(event)) {
                // Nothing is replayed when the TX goes into the buffer again. Else the replay ends at the commit event and not at a position,
                // because another server has other positions, and MariaDB can leave them out
                forwardTillPosition = null;
                clear();
            }
            if (!txBufferedAgain) {
                streamingChangeEventSource.handleEvent(partition, offsetContext, changeEventSourceContext, event);
                return;
            }
        }

        if (event.getHeader().getEventType() == EventType.QUERY) {
            QueryEventData command = streamingChangeEventSource.unwrapData(event);
            LOGGER.debug("Received query command: {}", event);
            String sql = command.getSql().trim();
            if (sql.equalsIgnoreCase("BEGIN")) {
                beginTransaction(partition, offsetContext, event);
            }
            else if (sql.equalsIgnoreCase("COMMIT")) {
                completeTransaction(partition, offsetContext, true, event);
            }
            else if (sql.equalsIgnoreCase("ROLLBACK")) {
                rollbackTransaction(offsetContext);
            }
            else {
                consumeEvent(partition, offsetContext, event);
            }
        }
        else if (event.getHeader().getEventType() == EventType.MARIADB_GTID) {
            // When the GTID_EVENT has flag 1 set (meaning there is no following commit),
            // then we don't create a new transaction for this. This typically happens
            // for DDL operations which are always transaction scoped.
            MariadbGtidEventData gtidEventData = (MariadbGtidEventData) event.getData();
            if ((gtidEventData.getFlags() & MariadbGtidEventData.FL_STANDALONE) == 0) {
                // signals a new transaction for MariaDB, treat like QUERY events with BEGIN
                beginTransaction(partition, offsetContext, event);
            }
            else {
                consumeEvent(partition, offsetContext, event);
            }
        }
        else if (event.getHeader().getEventType() == EventType.XID) {
            completeTransaction(partition, offsetContext, true, event);
        }
        else {
            consumeEvent(partition, offsetContext, event);
        }
    }

    /**
     * Whether we are replaying TX events from binlog that have not fit into the buffer before
     */
    private boolean isReplayingEventsBeyondBufferCapacity() {
        return forwardTillPosition != null;
    }

    private boolean isCommit(Event event) {
        return event.getHeader().getEventType() == EventType.XID || isQuery(event, "COMMIT");
    }

    private boolean isQuery(Event event, String sql) {
        return event.getHeader().getEventType() == EventType.QUERY
                && sql.equalsIgnoreCase(streamingChangeEventSource.<QueryEventData> unwrapData(event).getSql().trim());
    }

    /**
     * Adds an event to the buffer. If the transaction does not fit and cannot be read again, it is sent before its end, as without a buffer. That is only the
     * very first one, because the client cannot go back to an empty GTID set.
     */
    private void addToBufferOrSend(P partition, O offsetContext, Event event) {
        if (buffer.size() == capacity && "".equals(gtidSetBeforeTransaction)) {
            LOGGER.info("Buffer full, and there is no GTID to go back to, so the transaction is sent before its end");
            streamingChangeEventSource.getMetrics().onLargeTransaction();
            buffer.forEach(buffered -> streamingChangeEventSource.handleEvent(partition, offsetContext, changeEventSourceContext, buffered));
            buffer.clear();
            txSentBeforeEnd = true;
        }
        if (txSentBeforeEnd) {
            streamingChangeEventSource.handleEvent(partition, offsetContext, changeEventSourceContext, event);
        }
        else {
            addToBuffer(event);
        }
    }

    /**
     * Adds an event to the buffer if there is a space available. Otherwise, the whole transaction is read again later.
     *
     * @param event the event
     */
    private void addToBuffer(Event event) {
        if (isInBufferFullMode()) {
            return;
        }
        if (buffer.size() == capacity) {
            switchToBufferFullMode();
        }
        else {
            buffer.add(event);
        }
    }

    /**
     * Switches the buffer to operating in full-mode.
     */
    private void switchToBufferFullMode() {
        largeTxNotBufferedPosition = transactionPosition;
        LOGGER.info("Buffer full, will need to re-read the transaction from binlog from {}", largeTxNotBufferedPosition);
        streamingChangeEventSource.getMetrics().onLargeTransaction();
        // The transaction is read again from its start. From the middle of a statement, its rows would be lost, because their TABLE_MAP events come before them
        buffer.clear();
    }

    /**
     * @return true if the buffer is operating in full mode; false otherwise
     */
    private boolean isInBufferFullMode() {
        return largeTxNotBufferedPosition != null;
    }

    /**
     * Consumes the specific event.
     *
     * @param partition the partition where the event was committed
     * @param offsetContext the offset context
     * @param event the event
     */
    private void consumeEvent(P partition, O offsetContext, Event event) {
        if (txStarted) {
            addToBufferOrSend(partition, offsetContext, event);
        }
        else {
            if (event.getHeader().getEventType() == EventType.XA_PREPARE) {
                // The end of a prepared XA transaction. On MariaDB, its BEGIN still waits in the buffer when the other events have gone past it. A full buffer
                // would drop this BEGIN, and with it the GTID
                buffer.forEach(waiting -> streamingChangeEventSource.handleEvent(partition, offsetContext, changeEventSourceContext, waiting));
                buffer.clear();
            }
            streamingChangeEventSource.handleEvent(partition, offsetContext, changeEventSourceContext, event);
        }
    }

    /**
     * Starts the transaction. Records where it starts for later replay.
     *
     * @param partition the partition where the transaction was committed
     * @param offsetContext the offset context
     * @param event the event
     */
    private void beginTransaction(P partition, O offsetContext, Event event) {
        if (txStarted) {
            LOGGER.warn("New transaction started but the previous was not completed, processing the buffer");
            completeTransaction(partition, offsetContext, false, null);
        }
        else {
            transactionPosition = streamingChangeEventSource.getCurrentBinlogPosition();
            gtidSetBeforeTransaction = streamingChangeEventSource.getClientGtidSet();
            transactionConnectionId = streamingChangeEventSource.getConnectionId();
            txStarted = true;
        }
        addToBuffer(event);
    }

    /**
     * Sends all events from the buffer int a final handler. For large transactions it executes rewind
     * of binlog reader back to the start of the transaction.
     *
     * @param partition the partition where the transaction was committed
     * @param offsetContext the offset context
     * @param wellFormed true if the transaction is well-formed, false otherwise
     * @param event the event
     */
    private void completeTransaction(P partition, O offsetContext, boolean wellFormed, Event event) {
        LOGGER.debug("Committing transaction");
        if (event != null) {
            addToBufferOrSend(partition, offsetContext, event);
        }
        if (!txStarted) {
            LOGGER.warn("Commit requested but TX was not started before");
            wellFormed = false;
        }
        // The next transaction can begin before the end of this one. On a new connection, the old one has broken, and this transaction comes again. On the
        // same connection, it has no commit event, like a prepared XA transaction on MariaDB. Then it is sent, up to the next commit
        txBufferedAgain = event == null && streamingChangeEventSource.getConnectionId() != transactionConnectionId;
        if (isInBufferFullMode() && gtidSetBeforeTransaction != null) {
            // The client has added the GTID of the transaction, so the server would not send it again
            streamingChangeEventSource.rewindGtidSet(offsetContext, gtidSetBeforeTransaction);
            // By default the client sends no position with a GTID set. If it does (debezium/dbz#2914), it must not be behind the GTID event of the transaction
            largeTxNotBufferedPosition = new BinlogPosition("", 4);
        }
        LOGGER.debug("Executing events from buffer");
        for (Event e : buffer) {
            streamingChangeEventSource.handleEvent(partition, offsetContext, changeEventSourceContext, e);
        }
        LOGGER.debug("Executing events from binlog that have not fit into buffer");
        if (isInBufferFullMode()) {
            forwardTillPosition = streamingChangeEventSource.getCurrentBinlogPosition();
            streamingChangeEventSource.rewindBinaryLogClient(changeEventSourceContext, largeTxNotBufferedPosition);
        }
        streamingChangeEventSource.getMetrics().onCommittedTransaction();
        if (!wellFormed) {
            streamingChangeEventSource.getMetrics().onNotWellFormedTransaction();
        }
        clear();
    }

    /**
     * Rollback the transaction
     *
     * @param offsetContext the offset context
     */
    private void rollbackTransaction(O offsetContext) {
        LOGGER.debug("Rolling back transaction");
        boolean wellFormed = true;
        if (!txStarted && !isReplayingEventsBeyondBufferCapacity()) {
            LOGGER.warn("Rollback requested but TX was not started before");
            wellFormed = false;
        }
        streamingChangeEventSource.handleTransactionRollback(offsetContext);
        streamingChangeEventSource.getMetrics().onRolledBackTransaction();
        if (!wellFormed) {
            streamingChangeEventSource.getMetrics().onNotWellFormedTransaction();
        }
        clear();
    }

    /**
     * Cleans-up the buffer after the transaction is either thrown away or streamed into a Kafka topic
     */
    private void clear() {
        buffer.clear();
        largeTxNotBufferedPosition = null;
        txSentBeforeEnd = false;
        txStarted = false;
    }
}
