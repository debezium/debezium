/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.spi.storage;

import java.util.concurrent.Future;

import io.debezium.common.annotation.Incubating;

/**
 * The {@link OffsetStorageWriter} of a {@link TransactionalOffsetStore}, which can write the offsets of a flush in a transaction
 * that someone else commits. A flush in a transaction runs {@link #beginFlush(long, java.util.concurrent.TimeUnit)}, then
 * {@link #doFlush(Object)}, and then {@link #flushCommitted()} or {@link #flushAborted()}, depending on the end of the
 * transaction.
 *
 * @param <T> the type of transaction the writer can write in
 * @author Debezium Authors
 */
@Incubating
public interface TransactionalOffsetStorageWriter<T> extends OffsetStorageWriter {

    /**
     * Serializes the offsets of the flush, as {@link #doFlush(OffsetStore.Callback)} does, and writes them in the transaction
     * without committing it.
     *
     * @param transaction the open transaction
     * @return a future that completes when the transaction holds the offsets, or fails if they could not be written; the
     *         transaction should then be aborted
     * @throws Exception if the offsets could not be serialized or the write could not begin
     */
    Future<Void> doFlush(T transaction) throws Exception;

    /**
     * The transaction of the flush was committed: the flush is complete.
     */
    void flushCommitted();

    /**
     * The transaction of the flush was aborted, or its end is unknown: the offsets of the flush go back to the next one, as with
     * {@link #cancelFlush()}.
     */
    void flushAborted();
}
