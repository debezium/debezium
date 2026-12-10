/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.embedded.async;

import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.BiFunction;

import io.debezium.engine.DebeziumEngine.CommittedOffsets;
import io.debezium.spi.storage.OffsetStorageWriter;
import io.debezium.spi.storage.OffsetStore;
import io.debezium.spi.storage.TransactionalOffsetStorageWriter;

/**
 * Wraps the {@link OffsetStorageWriter} of the offset store to know which offsets each commit stored.
 * <p>
 * The writer of the store takes, when a flush begins, every offset marked since the last flush, and keeps it to itself. So this
 * writer keeps the marked offsets, and hands them to the writer of the store only when a flush begins: what it handed over is
 * what the flush stores. All the tasks of the engine share it, as they share the writer of the store.
 * <p>
 * The engine begins, cancels and completes the flushes while it holds the lock that serializes the commits, so at most one flush
 * is in progress.
 */
final class CommitTrackingOffsetStorageWriter implements OffsetStorageWriter {

    private final OffsetStorageWriter delegate;
    // The offsets marked since the last flush began, which the writer of the store does not have yet.
    private Map<Map<String, ?>, Map<String, ?>> pending = new HashMap<>();
    // The offsets of the flush in progress, if any.
    private Map<Map<String, ?>, Map<String, ?>> flushing;
    private long commits;

    CommitTrackingOffsetStorageWriter(OffsetStorageWriter delegate) {
        this.delegate = delegate;
    }

    @Override
    public synchronized void offset(Map<String, ?> partition, Map<String, ?> offset) {
        pending.put(partition, offset);
    }

    @Override
    public boolean beginFlush(long timeout, TimeUnit timeUnit) {
        return takePending() && beginFlush(timeout, timeUnit, (partition, offset) -> offset);
    }

    /**
     * Takes the offsets marked so far as the offsets of the next flush. The offsets marked from now on go to the flush after it.
     *
     * @return {@code false} if no offset was marked since the last flush
     */
    synchronized boolean takePending() {
        if (pending.isEmpty()) {
            return false;
        }
        flushing = pending;
        pending = new HashMap<>();
        return true;
    }

    /**
     * Gives back the offsets taken by {@link #takePending()} when their flush is not going to begin.
     */
    void cancelTaken() {
        restoreFlushing();
    }

    /**
     * Begins the flush of the offsets taken by {@link #takePending()}.
     *
     * @param entry makes the value that the store writes for the offset of a partition
     * @return {@code true} if the flush began; otherwise the offsets are kept for the next flush
     */
    boolean beginFlush(long timeout, TimeUnit timeUnit, BiFunction<Map<String, ?>, Map<String, ?>, Map<String, ?>> entry) {
        synchronized (this) {
            flushing.forEach((partition, offset) -> delegate.offset(partition, entry.apply(partition, offset)));
        }
        if (delegate.beginFlush(timeout, timeUnit)) {
            return true;
        }
        // The writer of the store keeps the offsets it was handed, and stores them with the next flush.
        restoreFlushing();
        return false;
    }

    @Override
    public void cancelFlush() {
        delegate.cancelFlush();
        restoreFlushing();
    }

    @Override
    public Future<Void> doFlush(OffsetStore.Callback<Void> callback) {
        return delegate.doFlush(callback);
    }

    /**
     * Writes the offsets of the flush in the transaction, with the writer of a transactional offset store.
     */
    @SuppressWarnings("unchecked")
    Future<Void> doFlush(Object transaction) throws Exception {
        return ((TransactionalOffsetStorageWriter<Object>) delegate).doFlush(transaction);
    }

    /**
     * The transaction in which {@link #doFlush(Object)} wrote the offsets was committed.
     */
    void flushCommitted() {
        ((TransactionalOffsetStorageWriter<?>) delegate).flushCommitted();
    }

    /**
     * The transaction in which {@link #doFlush(Object)} wrote the offsets was aborted, or its end is unknown: the offsets are kept for
     * the next flush.
     */
    void flushAborted() {
        ((TransactionalOffsetStorageWriter<?>) delegate).flushAborted();
        restoreFlushing();
    }

    /**
     * @return the number that the next commit gets if it succeeds
     */
    synchronized long nextCommitId() {
        return commits + 1;
    }

    /**
     * Records that the flush in progress stored its offsets.
     *
     * @return the offsets it stored, with the number of the commit
     */
    synchronized CommittedOffsets committed() {
        final Map<Map<String, ?>, Map<String, ?>> stored = Collections.unmodifiableMap(
                flushing == null ? Map.of() : new LinkedHashMap<>(flushing));
        flushing = null;
        return new Committed(++commits, stored);
    }

    // The offsets marked during the flush are newer than the ones of the flush, so they win.
    private synchronized void restoreFlushing() {
        if (flushing != null) {
            flushing.putAll(pending);
            pending = flushing;
            flushing = null;
        }
    }

    private record Committed(long id, Map<Map<String, ?>, Map<String, ?>> offsets) implements CommittedOffsets {
    }
}
