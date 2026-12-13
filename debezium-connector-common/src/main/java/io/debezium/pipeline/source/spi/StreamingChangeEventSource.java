/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.pipeline.source.spi;

import java.io.Closeable;
import java.util.Map;
import java.util.Optional;

import io.debezium.pipeline.monitor.OffsetActivityMonitor;
import io.debezium.pipeline.spi.OffsetContext;
import io.debezium.pipeline.spi.Partition;

/**
 * A change event source that emits events from a DB log, such as MySQL's binlog or similar.
 *
 * @author Gunnar Morling
 */
public interface StreamingChangeEventSource<P extends Partition, O extends OffsetContext>
        extends ChangeEventSource, Closeable {

    /**
     * Initializes the streaming source.
     * Called before incremental snapshot init.
     *
     * @throws InterruptedException
     */
    default void init(O offsetContext) throws InterruptedException {
    }

    /**
     * Executes this source. Implementations should regularly check via the given context if they should stop. If that's
     * the case, they should abort their processing and perform any clean-up needed, such as rolling back pending
     * transactions, releasing locks etc.
     *
     * @param context
     *            contextual information for this source's execution
     * @param partition
     *            the source partition from which the changes should be streamed
     * @param offsetContext
     * @return an indicator to the position at which the snapshot was taken
     * @throws InterruptedException
     *             in case the snapshot was aborted before completion
     */
    void execute(ChangeEventSourceContext context, P partition, O offsetContext) throws InterruptedException;

    /**
     * Executes this source for a single execution iteration. This is useful for iterating over multiple partitions and performing
     * an action if events were processed. For example, pausing a connector once no events were produced after iterating over all
     * partitions. Implementations should regularly check via the given context if they should stop. If that's
     * the case, they should abort their processing and perform any clean-up needed, such as rolling back pending
     * transactions, releasing locks etc.
     *
     * @param context
     *            contextual information for this source's execution
     * @param partition
     *            the source partition from which the changes should be streamed
     * @param offsetContext
     * @return true if events were processed during the iteration or false otherwise.
     * @throws InterruptedException
     *             in case the snapshot was aborted before completion
     */
    default boolean executeIteration(ChangeEventSourceContext context, P partition, O offsetContext) throws InterruptedException {
        throw new UnsupportedOperationException("Currently unsupported by the connector");
    }

    /**
     * Commits the given offset with the source database. Used by some connectors
     * like Postgres and Oracle to indicate how far the source TX log can be
     * discarded.
     */
    default void commitOffset(Map<String, ?> partition, Map<String, ?> offset) {
    }

    default O getOffsetContext() {
        return null;
    }

    /**
     * Returns the connector-specific offset activity monitor when the connector supports
     * stale offset detection. Called after {@link #init(OffsetContext)}; the returned monitor
     * is registered with the {@code OffsetActivityMonitorService} and invoked periodically
     * as the streaming source pulses the service during its streaming loop.
     */
    default Optional<OffsetActivityMonitor<P, O>> getOffsetActivityMonitor() {
        return Optional.empty();
    }

    /**
     * Indicates whether this streaming source invokes {@link io.debezium.pipeline.EventDispatcher#processSynchronousSignals()}
     * at its own explicit safepoints. When {@code false} (the default), {@link io.debezium.pipeline.EventDispatcher}
     * drains pending synchronous signals as a baseline after dispatching events.
     */
    default boolean hasExplicitSafepoints() {
        return false;
    }

    @Override
    default void close() {
    }
}
