/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.binlog.event;

import com.github.shyiko.mysql.binlog.event.TransactionPayloadEventData;

/**
 * The data of a compressed transaction whose events stay compressed until they are read with {@link #openEventReader()}.
 * <p>
 * {@link #getUncompressedEvents()} is always empty for this type. Use the reader to access the events instead, so that
 * the whole transaction is never held in memory.
 */
public class StreamingTransactionPayloadEventData extends TransactionPayloadEventData {

    /**
     * Creates the reader for a compressed payload.
     */
    @FunctionalInterface
    interface EventReaderFactory {
        TransactionPayloadEventReader open(byte[] compressedPayload, long uncompressedSize);
    }

    private final EventReaderFactory eventReaderFactory;

    StreamingTransactionPayloadEventData(EventReaderFactory eventReaderFactory) {
        this.eventReaderFactory = eventReaderFactory;
    }

    /**
     * Opens a new reader positioned at the first event of the transaction. The caller must close it.
     *
     * @return the reader; never null
     */
    public TransactionPayloadEventReader openEventReader() {
        return eventReaderFactory.open(getPayload(), getUncompressedSize());
    }

    /**
     * Describes the payload without its events, as listing them would require decompressing the transaction.
     */
    @Override
    public String toString() {
        return "StreamingTransactionPayloadEventData{compression_type=" + getCompressionType()
                + ", payload_size=" + getPayloadSize()
                + ", uncompressed_size=" + getUncompressedSize()
                + "}";
    }
}
