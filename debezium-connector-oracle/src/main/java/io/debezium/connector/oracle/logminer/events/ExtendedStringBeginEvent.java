/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.events;

import io.debezium.connector.oracle.logminer.parser.LogMinerDmlEntry;

/**
 * Represents a {@code 32K_BEGIN} LogMiner event.
 *
 * @author Chris Cranford
 */
public class ExtendedStringBeginEvent extends DmlEvent {

    private final String columnName;

    public ExtendedStringBeginEvent(LogMinerEventRow row, LogMinerDmlEntry dmlEntry, String columnName) {
        super(row, dmlEntry);
        this.columnName = columnName;
    }

    public String getColumnName() {
        return columnName;
    }

    @Override
    public String toString() {
        return "ExtendedStringBeginEvent{" +
                "columnName='" + columnName + '\'' +
                "} " + super.toString();
    }
}
