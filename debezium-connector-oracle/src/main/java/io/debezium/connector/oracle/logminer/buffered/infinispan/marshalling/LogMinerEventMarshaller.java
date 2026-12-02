/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.buffered.infinispan.marshalling;

import org.infinispan.protostream.SerializationContextInitializer;
import org.infinispan.protostream.annotations.ProtoSchema;

/**
 * An interface that is used by the ProtoStream framework to designate the adapters and path
 * to where the Protocol Buffers .proto file will be generated based on the adapters
 * at compile time.
 *
 * @author Chris Cranford
 */
@ProtoSchema(includeClasses = {
        LogMinerEventAdapter.class,
        DmlEventAdapter.class,
        SelectLobLocatorEventAdapter.class,
        LobWriteEventAdapter.class,
        LobEraseEventAdapter.class,
        TruncateEventAdapter.class,
        XmlBeginEventAdapter.class,
        XmlWriteEventAdapter.class,
        XmlEndEventAdapter.class,
        RedoSqlDmlEventAdapter.class,
        ExtendedStringBeginEventAdapter.class,
        ExtendedStringWriteEventAdapter.class,
        RollbackToSavepointEventAdapter.class,
        LogMinerRedoEventAdapter.class }, schemaFilePath = "/")
public interface LogMinerEventMarshaller extends SerializationContextInitializer {
}
