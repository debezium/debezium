/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.binlog.event;

import java.io.BufferedInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.Map;

import com.github.luben.zstd.Zstd;
import com.github.luben.zstd.ZstdException;
import com.github.luben.zstd.ZstdInputStream;
import com.github.shyiko.mysql.binlog.event.Event;
import com.github.shyiko.mysql.binlog.event.EventType;
import com.github.shyiko.mysql.binlog.event.TableMapEventData;
import com.github.shyiko.mysql.binlog.event.deserialization.EventDeserializer;
import com.github.shyiko.mysql.binlog.io.ByteArrayInputStream;

import io.debezium.DebeziumException;

/**
 * Reads the events of a compressed transaction payload one at a time.
 * <p>
 * Small payloads are decompressed at once. Larger ones are decompressed only as far as the events are read, so the
 * memory needed depends on the size of the largest event and not on the size of the transaction.
 * <p>
 * Instances are not thread-safe.
 */
public class TransactionPayloadEventReader implements AutoCloseable {

    /**
     * Payloads up to this uncompressed size, in bytes, are decompressed at once, which avoids the cost of setting up a
     * decompression stream for each small transaction.
     */
    static final int DECOMPRESS_AT_ONCE_LIMIT = 1024 * 1024;

    /**
     * The size, in bytes, of the buffer in front of the decompression stream. The events are parsed largely byte by
     * byte, and without the buffer each of these reads would be a separate call to the decompressor.
     */
    static final int DECOMPRESSION_BUFFER_SIZE = 64 * 1024;

    private final InputStream decompressedPayload;
    private final ByteArrayInputStream inputStream;
    private final EventDeserializer eventDeserializer;
    private final Map<Long, TableMapEventData> tableMapEventByTableId;

    /**
     * @param compressedPayload the zstd compressed events; never null
     * @param uncompressedSize the uncompressed size declared by the payload header, in bytes
     * @param eventDeserializer deserializes the individual events; never null
     * @param tableMapEventByTableId the table map events by table id, updated while the events are read; never null
     */
    TransactionPayloadEventReader(byte[] compressedPayload, long uncompressedSize, EventDeserializer eventDeserializer,
                                  Map<Long, TableMapEventData> tableMapEventByTableId) {
        try {
            this.decompressedPayload = open(compressedPayload, uncompressedSize);
        }
        catch (IOException e) {
            throw new DebeziumException("Failed to open a compressed transaction payload", e);
        }
        this.inputStream = new ByteArrayInputStream(decompressedPayload);
        this.eventDeserializer = eventDeserializer;
        this.tableMapEventByTableId = tableMapEventByTableId;
    }

    private static InputStream open(byte[] compressedPayload, long uncompressedSize) throws IOException {
        if (uncompressedSize > 0 && uncompressedSize <= DECOMPRESS_AT_ONCE_LIMIT) {
            final InputStream decompressed = decompressAtOnce(compressedPayload, (int) uncompressedSize);
            if (decompressed != null) {
                return decompressed;
            }
        }
        return new BufferedInputStream(new ZstdInputStream(new java.io.ByteArrayInputStream(compressedPayload)), DECOMPRESSION_BUFFER_SIZE);
    }

    /**
     * @return the decompressed payload, or null if it could not be decompressed into the declared size
     */
    private static InputStream decompressAtOnce(byte[] compressedPayload, int declaredUncompressedSize) {
        final byte[] decompressed = new byte[declaredUncompressedSize];
        try {
            final long size = Zstd.decompressByteArray(decompressed, 0, decompressed.length, compressedPayload, 0, compressedPayload.length);
            return new java.io.ByteArrayInputStream(decompressed, 0, (int) size);
        }
        catch (ZstdException e) {
            // The declared size can be too small, for example when the header has none and the compressed size is used
            // instead. Streaming does not depend on it, and fails with the actual error if the payload is corrupt.
            return null;
        }
    }

    /**
     * Reads the next event, and registers it for the rows events that follow if it is a table map event.
     *
     * @return the next event, or null if there are no more events
     * @throws DebeziumException if the payload cannot be decompressed or the event cannot be deserialized
     */
    public Event next() {
        try {
            final Event event = eventDeserializer.nextEvent(inputStream);
            if (event != null && event.getHeader().getEventType() == EventType.TABLE_MAP && event.getData() != null) {
                // The row deserializers look up the table map of the rows events that follow
                final TableMapEventData tableMapEvent = event.getData();
                tableMapEventByTableId.put(tableMapEvent.getTableId(), tableMapEvent);
            }
            return event;
        }
        catch (IOException | RuntimeException e) {
            // Corrupt data can also surface as an unchecked exception of the row deserializers
            throw new DebeziumException("Failed to read an event from a compressed transaction payload", e);
        }
    }

    /**
     * Releases the decompressor, including its native memory.
     */
    @Override
    public void close() {
        try {
            decompressedPayload.close();
        }
        catch (IOException e) {
            throw new DebeziumException("Failed to close a compressed transaction payload", e);
        }
    }
}
