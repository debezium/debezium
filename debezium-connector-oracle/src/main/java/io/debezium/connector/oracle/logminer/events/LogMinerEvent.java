/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.events;

import java.time.Instant;
import java.util.Objects;

import io.debezium.connector.oracle.Scn;
import io.debezium.relational.TableId;

/**
 * Base event class for all events read from Oracle LogMiner
 *
 * @author Chris Cranford
 */
public class LogMinerEvent {

    private final EventType eventType;
    private final Scn scn;
    private final TableId tableId;
    private final RowIdCodec.Packed rowId;
    private final String rsId;
    private final long changeTime;
    private final long transactionSequence;

    public LogMinerEvent(LogMinerEventRow row) {
        this(row.getEventType(), row.getScn(), row.getTableId(), RowIdCodec.encode(row.getRowId()), row.getRsId(), row.getChangeTime().toEpochMilli(),
                row.getTransactionSequence() == null ? 0L : row.getTransactionSequence());
    }

    /**
     * Creates an event from its stored values, when a {@link LogMinerRedoEvent} is read back from a buffer, with the row id
     * in its packed form and the change time in epoch milliseconds as the event holds them.
     */
    protected LogMinerEvent(EventType eventType, Scn scn, TableId tableId, RowIdCodec.Packed rowId, String rsId, long changeTime,
                            long transactionSequence) {
        this.eventType = eventType;
        this.scn = scn;
        this.tableId = tableId;
        this.rowId = rowId;
        this.rsId = rsId;
        this.changeTime = changeTime;
        this.transactionSequence = transactionSequence;
    }

    public EventType getEventType() {
        return eventType;
    }

    public Scn getScn() {
        return scn;
    }

    public TableId getTableId() {
        return tableId;
    }

    public RowIdCodec.Packed getRowId() {
        return rowId;
    }

    public String getRowIdAsString() {
        // Given this method decodes the value inline, it should be used infrequently.
        return RowIdCodec.decode(rowId);
    }

    public String getRsId() {
        return rsId;
    }

    public Instant getChangeTime() {
        return Instant.ofEpochMilli(changeTime);
    }

    /**
     * @return the row's {@code SEQUENCE#}, its position within the transaction
     */
    public long getTransactionSequence() {
        return transactionSequence;
    }

    /**
     * @return whether the event undoes earlier changes of its transaction, a {@code ROLLBACK TO SAVEPOINT}
     */
    public boolean isRollbackFlag() {
        return false;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        LogMinerEvent that = (LogMinerEvent) o;
        return eventType == that.eventType &&
                Objects.equals(scn, that.scn) &&
                Objects.equals(tableId, that.tableId) &&
                Objects.equals(rowId, that.rowId) &&
                Objects.equals(rsId, that.rsId) &&
                Objects.equals(changeTime, that.changeTime) &&
                transactionSequence == that.transactionSequence;
    }

    @Override
    public int hashCode() {
        return Objects.hash(eventType, scn, tableId, rowId, rsId, changeTime, transactionSequence);
    }

    @Override
    public String toString() {
        return "LogMinerEvent{" +
                "eventType=" + eventType +
                ", scn=" + scn +
                ", tableId=" + tableId +
                ", rowId='" + RowIdCodec.decode(rowId) + '\'' +
                ", rsId=" + rsId +
                ", changeTime=" + changeTime +
                ", transactionSequence=" + transactionSequence +
                '}';
    }
}
