/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.sqlserver;

import java.time.Instant;

import io.debezium.annotation.NotThreadSafe;
import io.debezium.connector.common.BaseSourceInfo;
import io.debezium.relational.TableId;

/**
 * Coordinates from the database log to establish the relation between the change streamed and the source log position.
 * Maps to {@code source} field in {@code Envelope}.
 *
 * @author Jiri Pechanec
 *
 */
@NotThreadSafe
public class SourceInfo extends BaseSourceInfo {

    public static final String CHANGE_LSN_KEY = "change_lsn";
    public static final String COMMIT_LSN_KEY = "commit_lsn";
    public static final String EVENT_SERIAL_NO_KEY = "event_serial_no";
    public static final String COMMAND_ID_KEY = "command_id";

    private Lsn changeLsn;
    private Lsn commitLsn;
    private Long eventSerialNo;
    private Integer commandId;
    private Instant sourceTime;
    private TableId tableId;

    protected SourceInfo(SqlServerConnectorConfig connectorConfig) {
        super(connectorConfig);
    }

    /**
     * @param lsn - LSN of the change in the database log
     */
    public void setChangeLsn(Lsn lsn) {
        changeLsn = lsn;
    }

    public Lsn getChangeLsn() {
        return changeLsn;
    }

    public Lsn getCommitLsn() {
        return commitLsn;
    }

    public Long getEventSerialNo() {
        return eventSerialNo;
    }

    /**
     * @param commitLsn - LSN of the {@code COMMIT} of the transaction whose part the change is
     */
    public void setCommitLsn(Lsn commitLsn) {
        this.commitLsn = commitLsn;
    }

    /**
     * @param eventSerialNo order of the change with the same value of commit and change LSN
     */
    public void setEventSerialNo(Long eventSerialNo) {
        this.eventSerialNo = eventSerialNo;
    }

    public Integer getCommandId() {
        return commandId;
    }

    public void setCommandId(Integer commandId) {
        this.commandId = commandId;
    }

    /**
     * @param instant a time at which the transaction commit was executed
     */
    public void setSourceTime(Instant instant) {
        sourceTime = instant;
    }

    public TableId getTableId() {
        return tableId;
    }

    /**
     * @param tableId - source table of the event
     */
    public void setTableId(TableId tableId) {
        this.tableId = tableId;
    }

    @Override
    public String toString() {
        return "SourceInfo [" +
                "serverName=" + serverName() +
                ", changeLsn=" + changeLsn +
                ", commitLsn=" + commitLsn +
                ", eventSerialNo=" + eventSerialNo +
                ", commandId=" + commandId +
                ", snapshot=" + snapshotRecord +
                ", sourceTime=" + sourceTime +
                "]";
    }

    /**
     * Returns the position of the change event: the commit LSN, the command id when the connector reads it, the change
     * LSN, and the number of the event among the events at that position, {@code event_serial_no}. After a restart, the
     * connector skips the changes up to the stored position and number and goes on counting from it, so an event read
     * again gets the same sequence. Compared value by value, the LSNs as strings and the numbers as numbers, the sequence
     * follows the order in which the connector reads the changes of a database.
     */
    @Override
    protected String sequence() {
        if (commitLsn == null || !commitLsn.isAvailable() || changeLsn == null || !changeLsn.isAvailable()) {
            return null;
        }
        return sequenceOf(commitLsn, commandId, changeLsn, eventSerialNo);
    }

    @Override
    protected Instant timestamp() {
        return sourceTime;
    }

    @Override
    protected String database() {
        if (tableId == null) {
            return null;
        }
        return tableId.catalog();
    }
}
