/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.sink.batch;

import io.debezium.metadata.CollectionId;
import io.debezium.sink.DebeziumSinkRecord;
import io.debezium.sink.SinkConnectorConfig;
import io.debezium.sink.SinkConnectorConfig.BufferMode;

/**
 * A buffer that deduplicates {@link DebeziumSinkRecord}s for optimal downstream writes.
 * <p>
 * In keyed mode, records with the same key overwrite previous entries (last-write-wins).
 * The {@link BufferMode} controls where the surviving record is placed:
 * <ul>
 * <li>{@link BufferMode#DEDUPLICATION}: the new record replaces the previous one at its original
 * position in the buffer.</li>
 * <li>{@link BufferMode#DEDUPLICATION_APPEND}: the previous record is removed and the new record is
 * appended at the end of the buffer, so entries stay ordered by each key's most recent event.</li>
 * </ul>
 * <p>
 * In keyless mode, a sequence counter ensures every record gets a unique internal key
 * (no deduplication of regular records is possible without keys).
 * <p>
 * Truncate events remove all pending records for the collection from the buffer
 * before the truncate is enqueued — an optimization since the truncate will clear the
 * downstream table anyway.
 *
 * @author rk3rn3r
 */
public class DeduplicatingBuffer extends AbstractBuffer implements Buffer {

    private final boolean keyed;
    private final BufferMode bufferMode;
    private long sequence = 0;

    public DeduplicatingBuffer(SinkConnectorConfig connectorConfig, boolean keyed) {
        super(connectorConfig);
        bufferMode = connectorConfig.getBufferMode();
        validateBufferMode(bufferMode);
        this.keyed = keyed;
    }

    private static void validateBufferMode(BufferMode mode) {
        if (!(BufferMode.DEDUPLICATION.equals(mode) || BufferMode.DEDUPLICATION_APPEND.equals(mode))) {
            throw new IllegalArgumentException(String.format("BufferMode '%s' is not compatible with DeduplicatingBuffer", mode));
        }
    }

    @Override
    public void truncate(CollectionId collectionId, DebeziumSinkRecord record) {
        // clear all entries with the same collectionId
        records.keySet().removeIf(batchKey -> batchKey.collectionId().equals(collectionId));
        records.put(new BatchKey(collectionId, record.key()), new BatchRecord(collectionId, record));
    }

    @Override
    public void enqueue(CollectionId collectionId, DebeziumSinkRecord record) {
        if (keyed) {
            BatchKey batchKey = new BatchKey(collectionId,
                    record.getFilteredKey(connectorConfig.getPrimaryKeyMode(), connectorConfig.getPrimaryKeyFields(), connectorConfig.fieldFilter()));
            if (BufferMode.DEDUPLICATION_APPEND.equals(bufferMode)) {
                // we want the new record added at the end of the buffer, keeping order by offset
                records.remove(batchKey);
                // with Java 21+ to be replaced by `records.putLast()`
            }
            records.put(batchKey, new BatchRecord(collectionId, record));
        }
        else {
            records.put(new BatchKey(collectionId, sequence++), new BatchRecord(collectionId, record));
        }
    }

}
