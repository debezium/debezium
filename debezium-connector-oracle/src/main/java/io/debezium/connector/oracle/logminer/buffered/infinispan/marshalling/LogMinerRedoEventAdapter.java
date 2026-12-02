/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.buffered.infinispan.marshalling;

import java.time.Instant;

import org.infinispan.protostream.annotations.ProtoAdapter;
import org.infinispan.protostream.annotations.ProtoFactory;
import org.infinispan.protostream.annotations.ProtoField;

import io.debezium.connector.oracle.Scn;
import io.debezium.connector.oracle.logminer.events.EventType;
import io.debezium.connector.oracle.logminer.events.LogMinerRedoEvent;

/**
 * An Infinispan ProtoStream adapter to marshall {@link LogMinerRedoEvent} instances.
 *
 * The underlying protocol buffer record consists of the following structure:
 * <pre>
 *     message LogMinerRedoEvent {
 *         // structure of the super type, LogMinerEventAdapter
 *         string tableName = 7;
 *         string tablespaceName = 8;
 *         string redoSql = 9;
 *         int32 status = 10;
 *         string info = 11;
 *         int64 transactionSequence = 12;
 *         int64 objectId = 13;
 *         int64 dataObjectId = 14;
 *         int32 thread = 15;
 *         bool rollbackFlag = 16;
 *     }
 * </pre>
 *
 * @author Chris Cranford
 */
@ProtoAdapter(LogMinerRedoEvent.class)
public class LogMinerRedoEventAdapter extends LogMinerEventAdapter {

    /**
     * A ProtoStream factory that creates {@link LogMinerRedoEvent} instances.
     *
     * @param eventType the event type
     * @param scn the system change number, must not be {@code null}
     * @param tableId the fully-qualified table name
     * @param rowId the Oracle row-id the change is associated with
     * @param rsId the Oracle rollback segment identifier
     * @param changeTime the time the change occurred
     * @param tableName the row's table name
     * @param tablespaceName the row's segment owner
     * @param redoSql the row's redo SQL
     * @param status the row's status
     * @param info the row's info
     * @param transactionSequence the row's sequence within the transaction
     * @param objectId the row's object identifier
     * @param dataObjectId the row's data object identifier
     * @param thread the row's redo thread
     * @param rollbackFlag whether the row undoes earlier changes of its transaction
     * @return the constructed LogMinerRedoEvent
     */
    @ProtoFactory
    public LogMinerRedoEvent factory(int eventType, String scn, String tableId, String rowId, String rsId, String changeTime,
                                     String tableName, String tablespaceName, String redoSql, int status, String info,
                                     long transactionSequence, long objectId, long dataObjectId, int thread, boolean rollbackFlag) {
        return new LogMinerRedoEvent(EventType.from(eventType), Scn.valueOf(scn), parseTableId(tableId), rowId, rsId, Instant.parse(changeTime),
                tableName, tablespaceName, redoSql, status, info, transactionSequence, objectId, dataObjectId, thread, rollbackFlag);
    }

    @ProtoField(number = 7)
    public String getTableName(LogMinerRedoEvent event) {
        return event.getTableName();
    }

    @ProtoField(number = 8)
    public String getTablespaceName(LogMinerRedoEvent event) {
        return event.getTablespaceName();
    }

    @ProtoField(number = 9)
    public String getRedoSql(LogMinerRedoEvent event) {
        return event.getRedoSql();
    }

    @ProtoField(number = 10, defaultValue = "0")
    public int getStatus(LogMinerRedoEvent event) {
        return event.getStatus();
    }

    @ProtoField(number = 11)
    public String getInfo(LogMinerRedoEvent event) {
        return event.getInfo();
    }

    @ProtoField(number = 12, defaultValue = "0")
    public long getTransactionSequence(LogMinerRedoEvent event) {
        return event.getTransactionSequence();
    }

    @ProtoField(number = 13, defaultValue = "0")
    public long getObjectId(LogMinerRedoEvent event) {
        return event.getObjectId();
    }

    @ProtoField(number = 14, defaultValue = "0")
    public long getDataObjectId(LogMinerRedoEvent event) {
        return event.getDataObjectId();
    }

    @ProtoField(number = 15, defaultValue = "0")
    public int getThread(LogMinerRedoEvent event) {
        return event.getThread();
    }

    @ProtoField(number = 16, defaultValue = "false")
    public boolean getRollbackFlag(LogMinerRedoEvent event) {
        return event.isRollbackFlag();
    }
}
