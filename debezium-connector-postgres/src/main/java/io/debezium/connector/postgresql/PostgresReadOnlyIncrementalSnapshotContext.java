/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.postgresql;

import java.util.Map;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.pipeline.source.snapshot.incremental.AbstractIncrementalSnapshotContext;
import io.debezium.pipeline.spi.OffsetContext;

/**
 * A class describing PostgreSQL read only incremental snapshot context state.
 *
 * @author Mario Fiore Vitale
 */
public class PostgresReadOnlyIncrementalSnapshotContext<T> extends AbstractIncrementalSnapshotContext<T> {

    private static final Logger LOGGER = LoggerFactory.getLogger(PostgresReadOnlyIncrementalSnapshotContext.class);

    private PgSnapshot lowWatermark;
    private PgSnapshot highWatermark;
    private PgSnapshot previousHighWatermark;
    private PgSnapshot previousLowWatermark;

    public PostgresReadOnlyIncrementalSnapshotContext() {
        this(false);
    }

    public PostgresReadOnlyIncrementalSnapshotContext(boolean useCatalogBeforeSchema) {
        super(useCatalogBeforeSchema);
    }

    public static <U> PostgresReadOnlyIncrementalSnapshotContext<U> load(Map<String, ?> offsets) {
        return load(offsets, false);
    }

    public static <U> PostgresReadOnlyIncrementalSnapshotContext<U> load(Map<String, ?> offsets, boolean useCatalogBeforeSchema) {
        PostgresReadOnlyIncrementalSnapshotContext<U> context = new PostgresReadOnlyIncrementalSnapshotContext<>(useCatalogBeforeSchema);
        init(context, offsets);
        return context;
    }

    public PgSnapshot getLowWatermark() {
        return lowWatermark;
    }

    public void setLowWatermark(PgSnapshot lowWatermark) {
        LOGGER.trace("Setting low watermark to {}", lowWatermark);
        this.lowWatermark = lowWatermark;
    }

    public PgSnapshot getHighWatermark() {
        return highWatermark;
    }

    public void setHighWatermark(PgSnapshot highWatermark) {
        LOGGER.trace("Setting high watermark to {}", highWatermark);
        this.highWatermark = highWatermark;
    }

    /**
     * The {@code xMax} of {@code pg_current_snapshot()} is the next transaction id not yet assigned, so a
     * transaction at or above it started after the watermark was taken and cannot be part of the chunk.
     * Both the streamed event path and the heartbeat path decide on this bound, and they have to agree.
     *
     * @param eventTxId the transaction id of the event, {@code null} after a non-transactional message
     * @return whether the window may be closed, {@code false} while a watermark or the id is missing
     */
    public boolean isPastHighWatermark(Long eventTxId) {
        if (highWatermark == null || eventTxId == null) {
            return false;
        }
        long effectiveXMax = Math.max(highWatermark.getXMax(), lowWatermark != null ? lowWatermark.getXMax() : highWatermark.getXMax());
        return eventTxId >= effectiveXMax;
    }

    public void updateWindowState(OffsetContext offsetContext) {

        Long eventTxId = offsetContext.getSourceInfo().getInt64(SourceInfo.TXID_KEY);
        LOGGER.trace("Received event with TxId {}", eventTxId);
        LOGGER.trace("Updating window. Window opened: {}, low watermark {}, high watermark {}", windowOpened, lowWatermark, highWatermark);

        if (!windowOpened && lowWatermark != null) {
            boolean pastLowWatermark = eventTxId >= lowWatermark.getXMin();
            if (pastLowWatermark) {
                LOGGER.debug("Current event txId {}, low watermark {}", eventTxId, lowWatermark);
                windowOpened = true;
            }
        }
        if (windowOpened && isPastHighWatermark(eventTxId)) {
            LOGGER.debug("Current event txId {}, high watermark {}", eventTxId, highWatermark);
            closeWindow();
        }
    }

    public boolean isWindowClosed() {
        return !windowOpened;
    }

    public void closeWindow() {
        LOGGER.trace("Window closed. Low and High watermark cleaned");
        windowOpened = false;
        previousHighWatermark = highWatermark;
        highWatermark = null;
        previousLowWatermark = lowWatermark;
        lowWatermark = null;
    }

    public boolean isTransactionVisible(Long eventTxId) {
        if (eventTxId == null || highWatermark == null) {
            return false;
        }
        return eventTxId.compareTo(highWatermark.getXMin()) <= 0;
    }

    public boolean watermarksChanged() {
        LOGGER.trace("previousLowWatermark {}, lowWatermark {}, previousHighWatermark {}, highWatermark {}", previousLowWatermark, lowWatermark, previousHighWatermark,
                highWatermark);
        if (previousLowWatermark == null || previousHighWatermark == null) {
            return true;
        }
        return !previousLowWatermark.equals(lowWatermark) || !previousHighWatermark.equals(highWatermark);
    }
}
