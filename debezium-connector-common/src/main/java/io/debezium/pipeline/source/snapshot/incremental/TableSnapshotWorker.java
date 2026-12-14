/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.pipeline.source.snapshot.incremental;

import static io.debezium.util.Loggings.maybeRedactSensitiveData;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;

import org.apache.kafka.connect.data.Struct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.jdbc.JdbcConnection;
import io.debezium.pipeline.notification.IncrementalSnapshotNotificationService.TableScanCompletionStatus;
import io.debezium.pipeline.spi.Partition;
import io.debezium.relational.Column;
import io.debezium.relational.RelationalDatabaseConnectorConfig;
import io.debezium.relational.RelationalDatabaseSchema;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import io.debezium.relational.TableSchema;
import io.debezium.spi.schema.DataCollectionId;
import io.debezium.util.ColumnUtils;
import io.debezium.util.RetryExecutor;

/**
 * Per-table state holder and chunk reader for parallel incremental snapshots.
 *
 * <p>Each worker owns one {@link TableSnapshotContext} (chunk position, maximum
 * key, schema reference) and writes into one per-table window buffer. The
 * {@code readOneChunk} method advances the table by exactly one chunk per
 * invocation, mirroring the upstream sequential pattern: each call corresponds
 * to one DBLog watermark window. The {@link
 * io.debezium.pipeline.EventDispatcher} drains the buffer at close-window and
 * re-invokes {@code readChunk} on the source for the next round.
 *
 * @author Ivan Senyk
 * @param <P> partition type
 * @param <T> data collection identifier type
 */
public class TableSnapshotWorker<P extends Partition, T extends DataCollectionId> {

    private static final Logger LOGGER = LoggerFactory.getLogger(TableSnapshotWorker.class);

    private final TableSnapshotContext<T> context;
    private final RelationalDatabaseConnectorConfig connectorConfig;
    private final RelationalDatabaseSchema databaseSchema;
    private final ChunkQueryBuilder<T> chunkQueryBuilder;
    private final Map<Struct, Object[]> windowBuffer;
    private final RetryExecutor retryPolicy;

    private Table currentTable;
    private List<Column> keyColumns;
    private long totalRowsRead = 0;
    private TableScanCompletionStatus completionStatus = TableScanCompletionStatus.SUCCEEDED;

    public TableSnapshotWorker(
                               TableSnapshotContext<T> context,
                               RelationalDatabaseConnectorConfig connectorConfig,
                               RelationalDatabaseSchema databaseSchema,
                               ChunkQueryBuilder<T> chunkQueryBuilder,
                               Map<Struct, Object[]> windowBuffer,
                               RetryExecutor retryPolicy) {
        this.context = context;
        this.connectorConfig = connectorConfig;
        this.databaseSchema = databaseSchema;
        this.chunkQueryBuilder = chunkQueryBuilder;
        this.windowBuffer = windowBuffer;
        this.retryPolicy = retryPolicy;
    }

    /**
     * Reads the next chunk of this worker's table using the supplied connection
     * and returns whether the table still has more data after this chunk.
     */
    public boolean readOneChunk(JdbcConnection conn) throws SQLException {
        final TableId tableId = (TableId) context.currentDataCollectionId().getId();

        // Resolved for every chunk, as the sequential reader does: streaming may have changed the schema since the last one.
        currentTable = databaseSchema.tableFor(tableId);
        if (currentTable == null) {
            return giveUp(TableScanCompletionStatus.UNKNOWN_SCHEMA, "Schema not found for table '{}', skipping its incremental snapshot", tableId, null);
        }
        currentTable = chunkQueryBuilder.prepareTable(context, currentTable);
        try {
            keyColumns = chunkQueryBuilder.getQueryColumns(context, currentTable);
        }
        catch (IllegalArgumentException e) {
            return giveUp(TableScanCompletionStatus.SKIPPED, "Incremental snapshot for table '{}' skipped", tableId, e);
        }
        if (keyColumns.isEmpty()) {
            return giveUp(TableScanCompletionStatus.NO_PRIMARY_KEY,
                    "Incremental snapshot for table '{}' skipped because the table has no primary keys", tableId, null);
        }

        if (context.maximumKey().isEmpty()) {
            final Object[] maximumKey;
            try {
                maximumKey = readMaximumKey(conn);
            }
            catch (SQLException e) {
                return giveUpUnlessConnectionLost(conn, "Failed to read maximum key for table '{}' after retries", tableId, e);
            }
            if (maximumKey == null) {
                return giveUp(TableScanCompletionStatus.EMPTY,
                        "No maximum key returned by the query, incremental snapshotting of table '{}' finished as it is empty", tableId, null);
            }
            context.maximumKey(maximumKey);
            context.totalRows(resolveTotalRowCount(conn, maximumKey));
            LOGGER.info("Incremental snapshot for table '{}' will end at position {}", tableId, maybeRedactSensitiveData(maximumKey));
        }

        if (isComplete()) {
            return false;
        }

        conn.commit();

        final String selectStatement = chunkQueryBuilder.buildChunkQuery(
                context, currentTable, context.currentDataCollectionId().getAdditionalCondition());

        LOGGER.trace("Chunk query for table '{}': {}", tableId, selectStatement);

        final boolean hasData;
        try {
            hasData = retryPolicy.executeWithRetry(
                    () -> executeChunkQuery(selectStatement, conn),
                    "read chunk for table " + tableId);
        }
        catch (SQLException e) {
            return giveUpUnlessConnectionLost(conn, "Failed to read a chunk of table '{}' after retries, skipping its incremental snapshot", tableId, e);
        }
        catch (RuntimeException e) {
            windowBuffer.clear();
            return giveUp(TableScanCompletionStatus.SQL_EXCEPTION, "Failed to read a chunk of table '{}', skipping its incremental snapshot", tableId, e);
        }

        return hasData && !isComplete();
    }

    /**
     * A failure on a connection that is still usable is a problem of this table, which leaves the snapshot as it does
     * in the sequential reader. A lost connection, or an interrupted read, fails the round instead, so that the
     * table resumes from its last emitted row after the restart.
     */
    private boolean giveUpUnlessConnectionLost(JdbcConnection conn, String message, TableId tableId, SQLException failure) throws SQLException {
        if (Thread.currentThread().isInterrupted() || !isUsable(conn)) {
            throw failure;
        }
        windowBuffer.clear();
        return giveUp(TableScanCompletionStatus.SQL_EXCEPTION, message, tableId, failure);
    }

    private static boolean isUsable(JdbcConnection conn) {
        try {
            return conn.isValid();
        }
        catch (SQLException e) {
            return false;
        }
    }

    /**
     * Mirrors the sequential source: the metadata estimate when the whole table is scanned, otherwise a count bounded by
     * the maximum key, both executed on this worker's connection so the builder's own connection is never shared
     * across threads. Best-effort: a failure only omits the per-table progress fields from the notifications.
     */
    private OptionalLong resolveTotalRowCount(JdbcConnection conn, Object[] maximumKey) {
        final Optional<String> additionalCondition = context.currentDataCollectionId().getAdditionalCondition();
        try {
            if (additionalCondition.isEmpty()) {
                final OptionalLong estimate = chunkQueryBuilder.estimateRowCount(context, currentTable, conn);
                if (estimate.isPresent() && estimate.getAsLong() > 0) {
                    return estimate;
                }
            }
            return chunkQueryBuilder.countRows(context, currentTable, additionalCondition, maximumKey, conn);
        }
        catch (RuntimeException e) {
            LOGGER.warn("Unable to resolve total row count for table '{}'; per-table progress will be omitted", currentTable.id(), e);
            return OptionalLong.empty();
        }
    }

    private Object[] readMaximumKey(JdbcConnection conn) throws SQLException {
        return retryPolicy.executeWithRetry(
                () -> conn.queryAndMap(
                        chunkQueryBuilder.buildMaxPrimaryKeyQuery(context, currentTable,
                                context.currentDataCollectionId().getAdditionalCondition()),
                        rs -> rs.next()
                                ? keyOf(conn.rowToArray(currentTable, rs,
                                        ColumnUtils.toArray(rs, currentTable)))
                                : null),
                "read maximum key for table " + context.currentDataCollectionId().getId());
    }

    private boolean giveUp(TableScanCompletionStatus status, String message, TableId tableId, Throwable t) {
        completionStatus = status;
        if (t != null) {
            LOGGER.warn(message, tableId, t);
        }
        else {
            LOGGER.warn(message, tableId);
        }
        return false;
    }

    /**
     * Why the table left the snapshot: {@code SUCCEEDED} when every chunk was read, otherwise the reason it was skipped.
     */
    public TableScanCompletionStatus completionStatus() {
        return completionStatus;
    }

    private boolean executeChunkQuery(String selectStatement, JdbcConnection conn) throws SQLException {
        final TableSchema tableSchema = databaseSchema.schemaFor(currentTable.id());
        boolean hasData = false;
        Object[] lastKey = null;

        try (PreparedStatement statement = chunkQueryBuilder.readTableChunkStatement(
                context, currentTable, selectStatement, conn);
                ResultSet rs = statement.executeQuery()) {
            final ColumnUtils.ColumnArray columnArray = ColumnUtils.toArray(rs, currentTable);
            while (rs.next()) {
                hasData = true;
                final Object[] row = conn.rowToArray(currentTable, rs, columnArray);
                lastKey = keyOf(row);
                final Struct keyStruct = tableSchema.keyFromColumnData(row);
                windowBuffer.put(keyStruct, row);
                totalRowsRead++;
            }
        }

        if (lastKey != null) {
            context.nextChunkPosition(lastKey);
        }
        return hasData;
    }

    /**
     * The chunk key of a row of this table, in query column order.
     */
    public Object[] keyOf(Object[] row) {
        return AbstractIncrementalSnapshotChangeEventSource.keyFromRow(row, keyColumns);
    }

    private boolean isComplete() {
        if (context.maximumKey().isEmpty()) {
            return false;
        }
        return isChunkPositionComplete(context.chunkEndPosititon(), context.maximumKey().get());
    }

    public static boolean isChunkPositionComplete(Object[] currentPos, Object[] maxKey) {
        if (currentPos == null || maxKey == null) {
            return false;
        }
        return Arrays.equals(currentPos, maxKey);
    }

    public TableSnapshotContext<T> getContext() {
        return context;
    }

    public long getTotalRowsRead() {
        return totalRowsRead;
    }
}
