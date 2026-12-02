/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.events;

/**
 * A LogMiner event that represents a {@code LOB_ERASE} operation.
 *
 * @author Chris Cranford
 */
public class LobEraseEvent extends LogMinerEvent {
    public LobEraseEvent(LogMinerEventRow row) {
        super(row);
    }

}
