/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.events;

import io.debezium.connector.oracle.logminer.parser.LogMinerDmlEntry;

/**
 * An event that represents the start of an XML document in the event stream.
 *
 * @author Chris Cranford
 */
public class XmlBeginEvent extends DmlEvent {

    private final String columnName;
    private final long transactionSequence;

    public XmlBeginEvent(LogMinerEventRow row, LogMinerDmlEntry dmlEntry, String columnName) {
        super(row, dmlEntry);
        this.columnName = columnName;
        this.transactionSequence = row.getTransactionSequence() == null ? 1L : row.getTransactionSequence();
    }

    public String getColumnName() {
        return columnName;
    }

    public long getTransactionSequence() {
        return transactionSequence;
    }

    @Override
    public String toString() {
        return "XmlBeginEvent{" +
                "columnName='" + columnName + '\'' +
                "} " + super.toString();
    }
}
