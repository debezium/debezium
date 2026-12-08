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

import io.debezium.engine.DebeziumEngine.CommittedOffsets;
import io.debezium.spi.storage.OffsetStorageWriter;
import io.debezium.spi.storage.OffsetStore;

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
        synchronized (this) {
            if (pending.isEmpty()) {
                return false;
            }
            flushing = pending;
            pending = new HashMap<>();
            flushing.forEach(delegate::offset);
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
