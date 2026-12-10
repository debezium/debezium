/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.storage.jdbc.offset;

import java.nio.ByteBuffer;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import io.debezium.config.Configuration;
import io.debezium.spi.storage.DefaultOffsetStorageWriter;
import io.debezium.spi.storage.OffsetStore;
import io.debezium.spi.storage.TransactionalOffsetStorageWriter;

/**
 * The writer of {@link JdbcOffsetBackingStore}, which can also write the offsets in the transaction of a commit participant: the
 * {@link Connection} of the participant, to the database of the store.
 * <p>
 * Debezium's {@link DefaultOffsetStorageWriter} serializes the offsets and writes them with the {@code set} of the store. During
 * {@link #doFlush(Connection)} that {@code set} writes them on the connection, and does not commit it.
 * <p>
 * The default writer considers a flush complete once its store wrote the offsets, which in a transaction is before the transaction
 * ends. So this writer keeps the offsets of the flush, and gives them back to the next flush when the transaction is aborted, unless
 * newer offsets of the same partitions were handed to it since. The offsets that the store reads change only when the transaction
 * is committed, so an aborted transaction leaves them as they were.
 *
 * @author Debezium Authors
 */
final class JdbcOffsetStorageWriter implements TransactionalOffsetStorageWriter<Connection> {

    private final JdbcOffsetBackingStore store;
    private final Routing routing;
    private final DefaultOffsetStorageWriter delegate;
    // The offsets handed to the writer since the last flush began, and the ones of the flush in progress.
    private Map<Map<String, ?>, Map<String, ?>> pending = new HashMap<>();
    private Map<Map<String, ?>, Map<String, ?>> flushing = Map.of();
    // The offsets that the flush wrote in the open transaction, which become the committed ones when it is committed.
    private Map<String, String> written;

    JdbcOffsetStorageWriter(JdbcOffsetBackingStore store, String namespace) {
        this.store = store;
        this.routing = new Routing();
        this.delegate = new DefaultOffsetStorageWriter(routing, namespace);
    }

    @Override
    public synchronized void offset(Map<String, ?> partition, Map<String, ?> offset) {
        pending.put(partition, offset);
        delegate.offset(partition, offset);
    }

    @Override
    public synchronized boolean beginFlush(long timeout, TimeUnit timeUnit) {
        if (!delegate.beginFlush(timeout, timeUnit)) {
            return false;
        }
        flushing = pending;
        pending = new HashMap<>();
        return true;
    }

    @Override
    public synchronized void cancelFlush() {
        delegate.cancelFlush();
        restoreFlushing();
    }

    @Override
    public synchronized Future<Void> doFlush(OffsetStore.Callback<Void> callback) {
        // Outside a transaction, the default writer restores the offsets itself when its write fails.
        flushing = Map.of();
        return delegate.doFlush(callback);
    }

    @Override
    public Future<Void> doFlush(Connection transaction) throws Exception {
        Objects.requireNonNull(transaction, "The transaction must not be null");
        final AtomicReference<Throwable> failure = new AtomicReference<>();
        final Future<Void> flush;
        routing.transaction = transaction;
        try {
            flush = delegate.doFlush((error, result) -> failure.compareAndSet(null, error));
        }
        finally {
            routing.transaction = null;
        }
        if (flush == null) {
            // The default writer returns no future when it cannot serialize the offsets.
            throw new IllegalStateException("The offsets could not be serialized.", failure.get());
        }
        // The store writes on the connection before the default writer returns, so the flush is already complete here.
        flush.get();
        synchronized (this) {
            written = routing.written;
            routing.written = null;
        }
        return flush;
    }

    @Override
    public synchronized void flushCommitted() {
        // The default writer completed the flush when the offsets were written in the transaction, so only the store is updated.
        if (written != null) {
            store.applyCommitted(written);
        }
        written = null;
        flushing = Map.of();
    }

    @Override
    public synchronized void flushAborted() {
        // Cancels the flush if the default writer did not complete it yet, and gives the offsets back to it.
        written = null;
        delegate.cancelFlush();
        restoreFlushing();
    }

    // The offsets of the flush in progress go back to the next flush, unless newer offsets of their partitions were handed over since.
    private void restoreFlushing() {
        flushing.forEach((partition, offset) -> {
            if (!pending.containsKey(partition)) {
                pending.put(partition, offset);
                delegate.offset(partition, offset);
            }
        });
        flushing = Map.of();
    }

    /**
     * The store that the default writer writes to: the store itself, or during {@link #doFlush(Connection)} the transaction.
     * It is used by one writer only, so the transaction is a plain field.
     */
    private final class Routing implements OffsetStore {

        private Connection transaction;
        private Map<String, String> written;

        @Override
        public Future<Void> set(Map<ByteBuffer, ByteBuffer> values, OffsetStore.Callback<Void> callback) {
            if (transaction == null) {
                return store.set(values, callback);
            }
            final Map<String, String> offsets = new HashMap<>();
            for (Map.Entry<ByteBuffer, ByteBuffer> entry : values.entrySet()) {
                if (entry.getKey() != null) {
                    offsets.put(store.fromByteBuffer(entry.getKey()), store.fromByteBuffer(entry.getValue()));
                }
            }
            Throwable error = null;
            try {
                store.writeInTransaction(transaction, offsets);
                written = offsets;
            }
            catch (SQLException | RuntimeException e) {
                error = e;
            }
            if (callback != null) {
                callback.onCompletion(error, null);
            }
            return error == null ? CompletableFuture.completedFuture(null) : CompletableFuture.failedFuture(error);
        }

        @Override
        public Future<Map<ByteBuffer, ByteBuffer>> get(Collection<ByteBuffer> keys) {
            return store.get(keys);
        }

        // The store is configured, started and stopped by the engine, not by its writers.
        @Override
        public void configure(Configuration config) {
        }

        @Override
        public void start() {
        }

        @Override
        public void stop() {
        }
    }
}
