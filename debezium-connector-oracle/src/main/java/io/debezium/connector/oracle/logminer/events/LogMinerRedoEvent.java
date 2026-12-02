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
 * A mined row as the transaction buffer stores it, with its redo SQL and no parsed values. The row is
 * parsed when its transaction commits, from the row that {@link LogMinerEventRow#fromRedoEvent} rebuilds.
 *
 * @author Chris Cranford
 */
public class LogMinerRedoEvent extends LogMinerEvent {

    private final String tableName;
    private final String tablespaceName;
    private final String redoSql;
    private final int status;
    private final String info;
    private final long transactionSequence;
    private final long objectId;
    private final long dataObjectId;
    private final short thread;
    private final boolean rollbackFlag;

    public LogMinerRedoEvent(LogMinerEventRow row) {
        super(row);
        this.tableName = row.getTableName();
        this.tablespaceName = row.getTablespaceName();
        this.redoSql = row.getRedoSql();
        this.status = row.getStatus();
        this.info = row.getInfo();
        this.transactionSequence = row.getTransactionSequence() == null ? 0L : row.getTransactionSequence();
        this.objectId = row.getObjectId();
        this.dataObjectId = row.getDataObjectId();
        this.thread = (short) row.getThread();
        this.rollbackFlag = row.isRollbackFlag();
    }

    public LogMinerRedoEvent(EventType eventType, Scn scn, TableId tableId, String rowId, String rsId, Instant changeTime,
                             String tableName, String tablespaceName, String redoSql, int status, String info,
                             long transactionSequence, long objectId, long dataObjectId, int thread, boolean rollbackFlag) {
        super(eventType, scn, tableId, rowId, rsId, changeTime);
        this.tableName = tableName;
        this.tablespaceName = tablespaceName;
        this.redoSql = redoSql;
        this.status = status;
        this.info = info;
        this.transactionSequence = transactionSequence;
        this.objectId = objectId;
        this.dataObjectId = dataObjectId;
        this.thread = (short) thread;
        this.rollbackFlag = rollbackFlag;
    }

    public String getTableName() {
        return tableName;
    }

    public String getTablespaceName() {
        return tablespaceName;
    }

    /**
     * @return the row's redo SQL with any continuation rows joined, may be {@code null}
     */
    public String getRedoSql() {
        return redoSql;
    }

    public int getStatus() {
        return status;
    }

    public String getInfo() {
        return info;
    }

    /**
     * @return the row's {@code SEQUENCE#}
     */
    public long getTransactionSequence() {
        return transactionSequence;
    }

    public long getObjectId() {
        return objectId;
    }

    public long getDataObjectId() {
        return dataObjectId;
    }

    /**
     * @return the row's redo thread
     */
    public int getThread() {
        return thread;
    }

    @Override
    public boolean isRollbackFlag() {
        return rollbackFlag;
    }

    @Override
    public boolean equals(Object o) {
        if (!super.equals(o)) {
            return false;
        }
        final LogMinerRedoEvent that = (LogMinerRedoEvent) o;
        return status == that.status
                && transactionSequence == that.transactionSequence
                && objectId == that.objectId
                && dataObjectId == that.dataObjectId
                && thread == that.thread
                && rollbackFlag == that.rollbackFlag
                && Objects.equals(tableName, that.tableName)
                && Objects.equals(tablespaceName, that.tablespaceName)
                && Objects.equals(redoSql, that.redoSql)
                && Objects.equals(info, that.info);
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), tableName, tablespaceName, redoSql, status, info, transactionSequence, objectId, dataObjectId, thread,
                rollbackFlag);
    }

    @Override
    public String toString() {
        return "LogMinerRedoEvent{" +
                "tableName='" + tableName + '\'' +
                ", tablespaceName='" + tablespaceName + '\'' +
                ", redoSql='" + redoSql + '\'' +
                ", status=" + status +
                ", info='" + info + '\'' +
                ", transactionSequence=" + transactionSequence +
                ", objectId=" + objectId +
                ", dataObjectId=" + dataObjectId +
                ", thread=" + thread +
                ", rollbackFlag=" + rollbackFlag +
                "} " + super.toString();
    }
}
