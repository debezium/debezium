/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.events;

/**
 * An event that represents the end of an XML document in the event stream.
 *
 * @author Chris Cranford
 */
public class XmlEndEvent extends LogMinerEvent {

    private final long transactionSequence;

    public XmlEndEvent(LogMinerEventRow row) {
        super(row);
        this.transactionSequence = row.getTransactionSequence() == null ? 1L : row.getTransactionSequence();
    }

    public long getTransactionSequence() {
        return transactionSequence;
    }

}
