/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.buffered.ehcache.serialization;

import java.io.IOException;

import io.debezium.connector.oracle.logminer.events.EventType;
import io.debezium.connector.oracle.logminer.events.LogMinerRedoEvent;

/**
 * A specialized implementation of {@link SerdesProvider} for {@link LogMinerRedoEvent} types.
 *
 * @author Chris Cranford
 */
public class LogMinerRedoEventSerdesProvider implements SerdesProvider<LogMinerRedoEvent> {
    @Override
    public Class<?> getJavaType() {
        return LogMinerRedoEvent.class;
    }

    @Override
    public void serialize(LogMinerRedoEvent event, SerializerOutputStream stream) throws IOException {
        stream.writeInt(event.getEventType().getValue());
        stream.writeScn(event.getScn());
        stream.writeTableId(event.getTableId());
        stream.writeString(event.getRowIdAsString());
        stream.writeString(event.getRsId());
        stream.writeInstant(event.getChangeTime());
        stream.writeString(event.getTableName());
        stream.writeString(event.getTablespaceName());
        stream.writeString(event.getRedoSql());
        stream.writeInt(event.getStatus());
        stream.writeString(event.getInfo());
        stream.writeLong(event.getTransactionSequence());
        stream.writeLong(event.getObjectId());
        stream.writeLong(event.getDataObjectId());
        stream.writeInt(event.getThread());
        stream.writeBoolean(event.isRollbackFlag());
    }

    @Override
    public void deserialize(DeserializationContext context, SerializerInputStream stream) throws IOException {
        context.addValue(EventType.from(stream.readInt()));
        context.addValue(stream.readScn());
        context.addValue(stream.readTableId());
        context.addValue(stream.readString());
        context.addValue(stream.readString());
        context.addValue(stream.readInstant());
        context.addValue(stream.readString());
        context.addValue(stream.readString());
        context.addValue(stream.readString());
        context.addValue(stream.readInt());
        context.addValue(stream.readString());
        context.addValue(stream.readLong());
        context.addValue(stream.readLong());
        context.addValue(stream.readLong());
        context.addValue(stream.readInt());
        context.addValue(stream.readBoolean());
    }
}
