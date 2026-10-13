/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.pipeline.source.snapshot.incremental;

import static io.debezium.pipeline.notification.IncrementalSnapshotNotificationService.TableScanCompletionStatus.EMPTY;
import static io.debezium.pipeline.notification.IncrementalSnapshotNotificationService.TableScanCompletionStatus.NO_PRIMARY_KEY;
import static io.debezium.pipeline.notification.IncrementalSnapshotNotificationService.TableScanCompletionStatus.SQL_EXCEPTION;
import static io.debezium.pipeline.notification.IncrementalSnapshotNotificationService.TableScanCompletionStatus.SUCCEEDED;
import static io.debezium.pipeline.notification.IncrementalSnapshotNotificationService.TableScanCompletionStatus.UNKNOWN_SCHEMA;
import static io.debezium.util.Loggings.maybeRedactSensitiveData;

import java.math.BigDecimal;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.SQLNonTransientConnectionException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.CompletionService;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorCompletionService;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.apache.kafka.connect.data.Struct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.DebeziumException;
import io.debezium.annotation.NotThreadSafe;
import io.debezium.data.SpecialValueDecimal;
import io.debezium.data.ValueWrapper;
import io.debezium.jdbc.JdbcConnection;
import io.debezium.pipeline.EventDispatcher;
import io.debezium.pipeline.notification.IncrementalSnapshotNotificationService.TableScanCompletionStatus;
import io.debezium.pipeline.notification.NotificationService;
import io.debezium.pipeline.signal.SignalPayload;
import io.debezium.pipeline.signal.actions.snapshotting.SnapshotConfiguration;
import io.debezium.pipeline.source.spi.DataChangeEventListener;
import io.debezium.pipeline.source.spi.SnapshotProgressListener;
import io.debezium.pipeline.spi.ChangeRecordEmitter;
import io.debezium.pipeline.spi.OffsetContext;
import io.debezium.pipeline.spi.Partition;
import io.debezium.relational.Column;
import io.debezium.relational.RelationalDatabaseConnectorConfig;
import io.debezium.relational.RelationalDatabaseSchema;
import io.debezium.relational.RelationalMetadataFactory;
import io.debezium.relational.RelationalSnapshotChangeEventSource;
import io.debezium.relational.SnapshotChangeRecordEmitter;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import io.debezium.relational.TableSchema;
import io.debezium.relational.Tables;
import io.debezium.schema.DatabaseSchema;
import io.debezium.schema.SchemaChangeEvent;
import io.debezium.spi.schema.DataCollectionId;
import io.debezium.util.Clock;
import io.debezium.util.ColumnUtils;
import io.debezium.util.RetryExecutor;
import io.debezium.util.Strings;
import io.debezium.util.Threads;
import io.debezium.util.Threads.Timer;

/**
 * An incremental snapshot change event source that emits events from a DB log interleaved with snapshot events.
 *
 * <p>Public methods are invoked from the connector task thread only; the
 * concurrent execution that powers the parallel snapshot is encapsulated by
 * {@link ParallelIncrementalSnapshotCoordinator}.
 */
@NotThreadSafe
public abstract class AbstractIncrementalSnapshotChangeEventSource<P extends Partition, T extends DataCollectionId>
        implements IncrementalSnapshotChangeEventSource<P, T> {

    private static final Logger LOGGER = LoggerFactory.getLogger(AbstractIncrementalSnapshotChangeEventSource.class);

    protected final RelationalDatabaseConnectorConfig connectorConfig;
    private final Clock clock;
    private final RelationalDatabaseSchema databaseSchema;
    private final SnapshotProgressListener<P> progressListener;
    private final DataChangeEventListener<P> dataListener;
    private long totalRowsScanned = 0;

    private Table currentTable;

    protected EventDispatcher<P, T> dispatcher;
    protected IncrementalSnapshotContext<T> context = null;
    protected JdbcConnection jdbcConnection;
    protected ChunkQueryBuilder<T> chunkQueryBuilder;
    protected final Map<Struct, Object[]> window = new LinkedHashMap<>();
    protected final NotificationService<P, ? extends OffsetContext> notificationService;
    protected volatile ParallelIncrementalSnapshotCoordinator<P, T> parallelCoordinator;
    private final int parallelSnapshotThreads;
    private boolean parallelInitPermanentlyDisabled;
    private volatile long lastParallelInitAttemptMs;
    private static final long PARALLEL_INIT_RETRY_LOG_THROTTLE_MS = 60_000L;
    protected final RetryExecutor retryPolicy;

    public AbstractIncrementalSnapshotChangeEventSource(RelationalDatabaseConnectorConfig config,
                                                        JdbcConnection jdbcConnection,
                                                        EventDispatcher<P, T> dispatcher,
                                                        DatabaseSchema<?> databaseSchema,
                                                        Clock clock,
                                                        SnapshotProgressListener<P> progressListener,
                                                        DataChangeEventListener<P> dataChangeEventListener,
                                                        NotificationService<P, ? extends OffsetContext> notificationService) {
        this.connectorConfig = config;
        this.jdbcConnection = jdbcConnection;
        this.chunkQueryBuilder = jdbcConnection.chunkQueryBuilder(config);
        this.dispatcher = dispatcher;
        this.databaseSchema = (RelationalDatabaseSchema) databaseSchema;
        this.clock = clock;
        this.progressListener = progressListener;
        this.dataListener = dataChangeEventListener;
        this.notificationService = notificationService;

        this.parallelSnapshotThreads = config.getSnapshotMaxThreads();
        this.parallelInitPermanentlyDisabled = false;
        if (parallelSnapshotThreads > 1) {
            tryInitializeParallelCoordinator();
        }
        else {
            LOGGER.info("Incremental snapshot running in single-threaded mode");
        }

        this.retryPolicy = new RetryExecutor(
                config.getIncrementalSnapshotRetryMaxAttempts(),
                config.getIncrementalSnapshotRetryInitialDelayMs(),
                config.getIncrementalSnapshotRetryMaxDelayMs(),
                config.getIncrementalSnapshotRetryBackoffMultiplier(),
                clock);
    }

    @Override
    @SuppressWarnings("unchecked")
    public void closeWindow(P partition, String id, OffsetContext offsetContext) throws InterruptedException {
        context = (IncrementalSnapshotContext<T>) offsetContext.getIncrementalSnapshotContext();
        LOGGER.trace("Closing Window {}", maybeRedactSensitiveData(context));
        if (!context.closeWindow(id)) {
            return;
        }
        sendWindowEvents(partition, offsetContext);
        readChunk(partition, offsetContext);
    }

    @Override
    public void pauseSnapshot(P partition, OffsetContext offsetContext) {
        context = (IncrementalSnapshotContext<T>) offsetContext.getIncrementalSnapshotContext();
        if (context.snapshotRunning() && !context.isSnapshotPaused()) {
            context.pauseSnapshot();
            progressListener.snapshotPaused(partition);
            notificationService.incrementalSnapshotNotificationService().notifyPaused(context, partition, offsetContext);
        }
    }

    @Override
    public void resumeSnapshot(P partition, OffsetContext offsetContext) throws InterruptedException {
        context = (IncrementalSnapshotContext<T>) offsetContext.getIncrementalSnapshotContext();
        if (context.snapshotRunning() && context.isSnapshotPaused()) {
            context.resumeSnapshot();
            progressListener.snapshotResumed(partition);
            notificationService.incrementalSnapshotNotificationService().notifyResumed(context, partition, offsetContext);
            readChunk(partition, offsetContext);
        }
    }

    @Override
    public void processSchemaChange(P partition, OffsetContext offsetContext, DataCollectionId dataCollectionId) throws InterruptedException {
        context = (IncrementalSnapshotContext<T>) offsetContext.getIncrementalSnapshotContext();
        if (dataCollectionId == null) {
            return;
        }
        if (parallelCoordinator != null && parallelCoordinator.rereadTable((T) dataCollectionId)) {
            return;
        }
        if (context.currentDataCollectionId() != null &&
                dataCollectionId.equals(context.currentDataCollectionId().getId())) {
            rereadChunk(partition, offsetContext);
        }
    }

    public void rereadChunk(P partition, OffsetContext offsetContext) throws InterruptedException {
        if (context == null) {
            return;
        }
        // Guard before resolving the window: when the snapshot is not running
        // currentDataCollectionId() can be null and would NPE on deref.
        if (!context.snapshotRunning() || !context.deduplicationNeeded()) {
            return;
        }
        final Map<Struct, Object[]> currentWindow = getWindowForDataCollection(context.currentDataCollectionId().getId());
        if (currentWindow.isEmpty()) {
            return;
        }
        currentWindow.clear();
        context.revertChunk();
        readChunk(partition, offsetContext);
    }

    protected String getSignalTableName(String dataCollectionId) {
        if (Strings.isNullOrEmpty(dataCollectionId)) {
            return dataCollectionId;
        }
        return jdbcConnection.quotedTableIdString(TableId.parse(dataCollectionId));
    }

    protected Map<Struct, Object[]> getWindowForDataCollection(T dataCollectionId) {
        if (parallelCoordinator != null) {
            return parallelCoordinator.getWindowBuffer(dataCollectionId);
        }
        return window;
    }

    /**
     * Returns true if any per-table window buffer (parallel mode) or the
     * legacy single window (sequential mode) currently holds events. In
     * parallel mode the legacy {@code window} field is always empty because
     * chunk reads write into the coordinator's per-table buffers. A check on
     * {@code window} alone would therefore skip {@link #deduplicateWindow}
     * entirely on inbound CDC messages.
     */
    protected boolean hasOpenWindow() {
        return parallelCoordinator != null
                ? parallelCoordinator.hasAnyBufferedEvents()
                : !window.isEmpty();
    }

    protected void sendWindowEvents(P partition, OffsetContext offsetContext) throws InterruptedException {
        if (parallelCoordinator != null) {
            sendParallelWindowEvents(partition, offsetContext);
            return;
        }

        // No currentDataCollectionId() deref: it can be null on a window close after the last collection.
        LOGGER.debug("Sending {} events from window buffer", window.size());
        offsetContext.incrementalSnapshotEvents();
        for (Object[] row : window.values()) {
            sendEvent(partition, dispatcher, offsetContext, row);
        }
        offsetContext.postSnapshotCompletion();
        window.clear();
    }

    private void sendParallelWindowEvents(P partition, OffsetContext offsetContext) throws InterruptedException {
        final Map<T, Map<Struct, Object[]>> buffers = parallelCoordinator.getAllWindowBuffers();

        offsetContext.incrementalSnapshotEvents();
        for (Map.Entry<T, Map<Struct, Object[]>> entry : buffers.entrySet()) {
            final T tableId = entry.getKey();
            final Map<Struct, Object[]> tableWindow = entry.getValue();
            if (tableWindow.isEmpty()) {
                continue;
            }
            for (Object[] row : tableWindow.values()) {
                sendEventForDataCollection(partition, offsetContext, tableId, row);
            }
            tableWindow.clear();
            final TableSnapshotWorker<P, T> worker = parallelCoordinator.getActiveWorkers().get(tableId);
            if (worker != null) {
                worker.getContext().markChunkDrained();
            }
        }
        offsetContext.postSnapshotCompletion();
    }

    protected void sendEvent(P partition, EventDispatcher<P, T> dispatcher, OffsetContext offsetContext, Object[] row) throws InterruptedException {
        context.sendEvent(keyFromRow(row));
        offsetContext.event(context.currentDataCollectionId().getId(), clock.currentTimeAsInstant());
        dispatcher.dispatchSnapshotEvent(partition, context.currentDataCollectionId().getId(),
                getChangeRecordEmitter(partition, context.currentDataCollectionId().getId(), offsetContext, row),
                dispatcher.getIncrementalSnapshotChangeEventReceiver(dataListener));
    }

    private void sendEventForDataCollection(P partition, OffsetContext offsetContext, T dataCollectionId, Object[] row) throws InterruptedException {
        offsetContext.event(dataCollectionId, clock.currentTimeAsInstant());
        dispatcher.dispatchSnapshotEvent(partition, dataCollectionId,
                getChangeRecordEmitter(partition, dataCollectionId, offsetContext, row),
                dispatcher.getIncrementalSnapshotChangeEventReceiver(dataListener));
    }

    /**
     * Returns a {@link ChangeRecordEmitter} producing the change records for
     * the given table row.
     */
    protected ChangeRecordEmitter<P> getChangeRecordEmitter(P partition, T dataCollectionId,
                                                            OffsetContext offsetContext, Object[] row) {
        return new SnapshotChangeRecordEmitter<>(partition, offsetContext, row, clock, connectorConfig);
    }

    @SuppressWarnings("unchecked")
    protected void deduplicateWindow(DataCollectionId dataCollectionId, Object key) {
        if (parallelCoordinator == null) {
            if (context.currentDataCollectionId() == null
                    || !context.currentDataCollectionId().getId().equals(dataCollectionId)) {
                return;
            }
        }
        if (key instanceof Struct) {
            final Map<Struct, Object[]> tableWindow = getWindowForDataCollection((T) dataCollectionId);
            if (tableWindow.remove((Struct) key) != null) {
                LOGGER.info("Removed '{}' from window", maybeRedactSensitiveData(key));
            }
        }
    }

    /**
     * Update low watermark for the incremental snapshot chunk
     */
    protected abstract void emitWindowOpen(P partition, OffsetContext offsetContext) throws SQLException;

    /**
     * Update high watermark for the incremental snapshot chunk
     */
    protected abstract void emitWindowClose(P partition, OffsetContext offsetContext) throws Exception;

    /**
     * Whether this implementation can read chunks in parallel on dedicated connections.
     * Implementations returning {@code true} must also override {@link #createSnapshotConnection()}.
     */
    protected boolean supportsParallelSnapshot() {
        return false;
    }

    /**
     * Creates a new dedicated JDBC connection for parallel snapshot worker threads.
     * Must NOT return the main streaming connection. Only called when
     * {@link #supportsParallelSnapshot()} returns {@code true}.
     */
    protected JdbcConnection createSnapshotConnection() throws SQLException {
        throw new IllegalStateException(getClass().getSimpleName()
                + " declares parallel snapshot support but does not override createSnapshotConnection()");
    }

    @Override
    @SuppressWarnings("unchecked")
    public void init(P partition, OffsetContext offsetContext) {
        if (offsetContext == null) {
            LOGGER.info("Empty incremental snapshot change event source started, no action needed");
            postIncrementalSnapshotCompleted();
            return;
        }
        context = (IncrementalSnapshotContext<T>) offsetContext.getIncrementalSnapshotContext();
        if (!context.snapshotRunning()) {
            LOGGER.info("No incremental snapshot in progress, no action needed on start");
            postIncrementalSnapshotCompleted();
            return;
        }

        LOGGER.info("Incremental snapshot in progress detected. Validating restored state...");
        if (!validateRestoredContext(context)) {
            LOGGER.warn("Restored snapshot context validation failed. Resetting snapshot context.");
            postIncrementalSnapshotCompleted();
            return;
        }

        LOGGER.info("Incremental snapshot resuming from: table={}, chunk position={}",
                context.currentDataCollectionId() != null ? context.currentDataCollectionId().getId() : "start",
                context.chunkEndPosititon() != null ? java.util.Arrays.toString(context.chunkEndPosititon()) : "start");

        if (parallelCoordinator != null) {
            try {
                parallelCoordinator.ensurePoolOpen();
            }
            catch (SQLException e) {
                throw new DebeziumException("Failed to reopen parallel snapshot connection pool on restart", e);
            }
        }

        try {
            preIncrementalSnapshotStart();
            progressListener.snapshotStarted(partition);
            readChunk(partition, offsetContext);
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new DebeziumException("Reading of initial chunk after connector restart was interrupted", e);
        }
        LOGGER.info("Incremental snapshot resumed successfully after restart");
    }

    protected void readChunk(P partition, OffsetContext offsetContext) throws InterruptedException {

        LOGGER.trace("Reading chunk");
        checkAndProcessStopFlag(partition, offsetContext);
        if (!context.snapshotRunning()) {
            LOGGER.info("Skipping read chunk because snapshot is not running");
            postIncrementalSnapshotCompleted();
            return;
        }
        if (context.isSnapshotPaused()) {
            LOGGER.info("Incremental snapshot was paused.");
            return;
        }
        boolean windowOpened = false;
        boolean windowClosed = false;

        if (parallelCoordinator == null) {
            tryInitializeParallelCoordinator();
        }

        if (parallelCoordinator != null) {
            if (context instanceof AbstractIncrementalSnapshotContext<?>) {
                ((AbstractIncrementalSnapshotContext<T>) context).setParallelCoordinator(parallelCoordinator);
            }
            try {
                parallelCoordinator.ensureInitializedFromContext(context, createWorkerFactory());
            }
            catch (SQLException e) {
                throw new DebeziumException("Failed to re-initialize parallel coordinator on resume", e);
            }
        }

        if (parallelCoordinator != null && parallelCoordinator.hasActiveTables()) {
            readParallelRound(partition, offsetContext);
            return;
        }

        JdbcConnection effectiveConnection = null;
        boolean acquiredPoolConnection = false;
        boolean createdOnDemandConnection = false;
        boolean discardEffectiveConnection = false;

        try {
            if (parallelCoordinator != null) {
                JdbcConnection pooled = null;
                try {
                    pooled = parallelCoordinator.borrowConnection();
                }
                catch (SQLException borrowFailure) {
                    LOGGER.warn("Failed to reallocate pooled snapshot connection, falling back to on-demand", borrowFailure);
                }
                if (pooled != null) {
                    effectiveConnection = pooled;
                    acquiredPoolConnection = true;
                }
                else {
                    effectiveConnection = createSnapshotConnection();
                    createdOnDemandConnection = true;
                    LOGGER.info("Created on-demand snapshot connection for table '{}'",
                            context.currentDataCollectionId() != null ? context.currentDataCollectionId().getId() : "unknown");
                }
            }
            else {
                effectiveConnection = jdbcConnection;
            }

            preReadChunk(context);
            // This commit should be unnecessary and might be removed later
            effectiveConnection.commit();
            context.startNewChunk();
            emitWindowOpen(partition, offsetContext);
            windowOpened = true;
            LOGGER.trace("Window open emitted");
            while (context.snapshotRunning()) {

                LOGGER.trace("Checking if current table is invalid");
                if (isTableInvalid(partition, offsetContext)) {
                    continue;
                }
                if (connectorConfig.isIncrementalSnapshotSchemaChangesEnabled() && !schemaHistoryIsUpToDate()) {
                    // Schema has changed since the previous window.
                    // Closing the current window and repeating schema verification within the following window.
                    break;
                }
                final TableId currentTableId = (TableId) context.currentDataCollectionId().getId();
                if (context.maximumKey().isEmpty()) {
                    currentTable = chunkQueryBuilder.prepareTable(context, refreshTableSchema(currentTable));
                    Object[] maximumKey;
                    try {
                        final JdbcConnection connForMaxKey = effectiveConnection;
                        maximumKey = retryPolicy.executeWithRetry(
                                () -> connForMaxKey.queryAndMap(
                                        chunkQueryBuilder.buildMaxPrimaryKeyQuery(context, currentTable, context.currentDataCollectionId().getAdditionalCondition()),
                                        rs -> {
                                            if (!rs.next()) {
                                                return null;
                                            }
                                            return keyFromRow(connForMaxKey.rowToArray(currentTable, rs,
                                                    ColumnUtils.toArray(rs, currentTable)));
                                        }),
                                "read maximum key for table " + currentTableId);
                        context.maximumKey(maximumKey);
                    }
                    catch (SQLException e) {
                        rollbackQuietly();
                        discardEffectiveConnection |= closeOrDiscardOnConnectionFailure(e, effectiveConnection);
                        LOGGER.error("Failed to read maximum key for table {} after retries", currentTableId, e);
                        notificationService.incrementalSnapshotNotificationService().notifyTableScanCompleted(context, partition, offsetContext, totalRowsScanned,
                                SQL_EXCEPTION);
                        nextDataCollection(partition, offsetContext);
                        continue;
                    }
                    if (context.maximumKey().isEmpty()) {
                        LOGGER.info("No maximum key returned by the query, incremental snapshotting of table '{}' finished as it is empty",
                                currentTableId);
                        notificationService.incrementalSnapshotNotificationService().notifyTableScanCompleted(context, partition, offsetContext, totalRowsScanned, EMPTY);
                        nextDataCollection(partition, offsetContext);
                        continue;
                    }
                    if (LOGGER.isInfoEnabled()) {
                        LOGGER.info("Incremental snapshot for table '{}' will end at position {}",
                                currentTableId,
                                maybeRedactSensitiveData(context.maximumKey().orElse(new Object[0])));
                    }
                    context.totalRows(resolveTotalRowCount(currentTable, context.currentDataCollectionId().getAdditionalCondition(), maximumKey));
                }

                try {
                    if (createDataEventsForTable(partition, effectiveConnection)) {

                        if (!context.snapshotRunning()) { // A stop signal has been processed and window cleared.
                            return;
                        }

                        @SuppressWarnings("unchecked")
                        final Map<Struct, Object[]> currentWindow = getWindowForDataCollection((T) currentTableId);

                        if (currentWindow.isEmpty()) {
                            LOGGER.info("No data returned by the query, incremental snapshotting of table '{}' finished",
                                    currentTableId);

                            notificationService.incrementalSnapshotNotificationService().notifyTableScanCompleted(context, partition, offsetContext, totalRowsScanned,
                                    SUCCEEDED);

                            tableScanCompleted(partition);
                            nextDataCollection(partition, offsetContext);
                        }
                        else {

                            notificationService.incrementalSnapshotNotificationService().notifyInProgress(context, partition, offsetContext, totalRowsScanned);
                            break;
                        }
                    }
                    else {
                        context.revertChunk();
                        break;
                    }
                }
                catch (SQLException e) {
                    rollbackQuietly();
                    // Safe to discard the rows read so far only because the table is abandoned right below:
                    // nextDataCollection resets the chunk position too, so nothing is left half read. Were the
                    // table ever kept instead, this would have to revert the chunk or those rows would be
                    // skipped for good, the chunk position having already moved past them.
                    window.clear();
                    discardEffectiveConnection |= closeOrDiscardOnConnectionFailure(e, effectiveConnection);
                    notificationService.incrementalSnapshotNotificationService().notifyTableScanCompleted(context, partition, offsetContext, totalRowsScanned,
                            SQL_EXCEPTION);
                    nextDataCollection(partition, offsetContext);
                }
            }
            emitWindowClose(partition, offsetContext);
            windowClosed = true;
            LOGGER.trace("Window close emitted");
        }
        catch (SQLException e) {
            rollbackQuietly();
            // warnAndSkip abandons the table, so discarding its rows loses nothing that is still wanted. See
            // the note on the same call in the chunk catch above before keeping the table here instead.
            window.clear();
            discardEffectiveConnection |= closeOrDiscardOnConnectionFailure(e, effectiveConnection);
            warnAndSkip(partition, offsetContext,
                    SQL_EXCEPTION,
                    "SQL error while executing incremental snapshot for table '%s', skipping and continuing streaming"
                            .formatted(currentDataCollectionIdOrUnknown()),
                    e);
        }
        catch (Exception e) {
            // No rollback here, not even on PostgreSQL: a non-SQL failure (unknown column, invalid
            // surrogate key, ...) does not abort a transaction, so there is nothing to roll back.
            // Rolling back on a connector that streams changes through this same connection (DB2) would
            // close its result set and stop the connector.
            window.clear();
            warnAndSkip(partition, offsetContext,
                    SQL_EXCEPTION,
                    "Error while executing incremental snapshot for table '%s', skipping and continuing streaming".formatted(currentDataCollectionIdOrUnknown()),
                    e);
        }
        finally {
            // A window left open would never be closed by a read-only source, stalling the round. Only
            // worth closing while the snapshot is still running: once it has ended, every entry point that
            // could read a further chunk is guarded by snapshotRunning(), so there is nothing left to stall.
            // The buffer needs no clearing here, every route to an open window having come through a catch.
            if (windowOpened && !windowClosed && context.snapshotRunning()) {
                try {
                    emitWindowClose(partition, offsetContext);
                }
                catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    LOGGER.error("Interrupted while closing window after error", e);
                }
                catch (Exception e) {
                    LOGGER.error("Failed to close window after error", e);
                }
            }
            if (acquiredPoolConnection && effectiveConnection != null) {
                if (discardEffectiveConnection) {
                    parallelCoordinator.discardConnection(effectiveConnection);
                }
                else {
                    parallelCoordinator.returnConnection(effectiveConnection);
                }
            }
            else if (createdOnDemandConnection && effectiveConnection != null) {
                try {
                    effectiveConnection.close();
                }
                catch (Exception e) {
                    LOGGER.debug("Error closing on-demand snapshot connection", e);
                }
            }

            postReadChunk(context);
            if (!context.snapshotRunning()) {
                postIncrementalSnapshotCompleted();
            }
        }
    }

    /**
     * Reads one chunk per active table in parallel, inside a single DBLog
     * watermark window. The closeWindow callback drains all per-table buffers
     * and re-invokes readChunk for the next round, mirroring the upstream
     * sequential pattern but with N concurrent DB reads per round.
     *
     * <p>Memory is bounded to {@code threadCount × chunkSize} regardless of
     * total table size, matching the upstream sequential guarantee.
     */
    private void readParallelRound(P partition, OffsetContext offsetContext) throws InterruptedException {
        // Process completions from the PREVIOUS round: their last-chunk data
        // has been drained by sendParallelWindowEvents (called from closeWindow
        // before readChunk re-enters here), so buffers can now be released.
        for (T tableId : parallelCoordinator.consumeCompletedTables()) {
            final TableSnapshotWorker<P, T> worker = parallelCoordinator.getActiveWorkers().get(tableId);
            final long rowsRead = worker != null ? worker.getTotalRowsRead() : 0;
            LOGGER.info("Parallel snapshot of table '{}' completed ({} rows)", tableId, rowsRead);
            progressListener.rowsScanned(partition, (TableId) tableId, rowsRead);
            progressListener.dataCollectionSnapshotCompleted(partition, (TableId) tableId, rowsRead);
            notificationService.incrementalSnapshotNotificationService()
                    .notifyTableScanCompleted(context, partition, offsetContext, rowsRead, SUCCEEDED, tableId);
            parallelCoordinator.markTableComplete(tableId);
            parallelCoordinator.removeWindowBuffer(tableId);
            context.nextDataCollection();
        }

        if (!parallelCoordinator.hasActiveTables()) {
            return;
        }

        try {
            emitWindowOpen(partition, offsetContext);
        }
        catch (SQLException e) {
            throw new DebeziumException("Failed to open watermark window for parallel round", e);
        }

        final List<T> completedThisRound = Collections.synchronizedList(new ArrayList<>());
        final Map<T, TableSnapshotWorker<P, T>> activeWorkers = parallelCoordinator.getActiveWorkers();

        DebeziumException primaryFailure = null;
        try {
            CompletionService<Void> completion = new ExecutorCompletionService<>(parallelCoordinator.getExecutor());
            int submittedTasks = 0;
            for (Map.Entry<T, TableSnapshotWorker<P, T>> entry : activeWorkers.entrySet()) {
                final T tableId = entry.getKey();
                final TableSnapshotWorker<P, T> worker = entry.getValue();

                completion.submit(() -> {
                    final JdbcConnection conn;
                    try {
                        conn = parallelCoordinator.borrowConnection();
                    }
                    catch (SQLException borrowFailure) {
                        throw new DebeziumException(
                                "Failed to allocate snapshot connection on " + Thread.currentThread().getName(),
                                borrowFailure);
                    }
                    if (conn == null) {
                        throw new DebeziumException(
                                "Parallel snapshot pool unavailable on " + Thread.currentThread().getName());
                    }
                    boolean discardConnection = false;
                    try {
                        boolean hasMore = worker.readOneChunk(conn);
                        if (!hasMore) {
                            completedThisRound.add(tableId);
                        }
                    }
                    catch (SQLNonTransientConnectionException e) {
                        discardConnection = true;
                        throw e;
                    }
                    finally {
                        if (discardConnection) {
                            parallelCoordinator.discardConnection(conn);
                        }
                        else {
                            parallelCoordinator.returnConnection(conn);
                        }
                    }
                    return null;
                });
                submittedTasks++;
            }

            try {
                for (int i = 0; i < submittedTasks; i++) {
                    completion.take().get();
                }
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                primaryFailure = new DebeziumException("Parallel round interrupted", e);
            }
            catch (ExecutionException e) {
                primaryFailure = new DebeziumException("Parallel round worker failed", e);
            }
        }
        finally {
            // Window must always close: a leaked open window blocks any later snapshot signal.
            try {
                emitWindowClose(partition, offsetContext);
            }
            catch (Exception closeError) {
                if (primaryFailure != null) {
                    primaryFailure.addSuppressed(closeError);
                }
                else {
                    primaryFailure = new DebeziumException("Failed to close watermark window for parallel round", closeError);
                }
            }
        }

        if (primaryFailure != null) {
            throw primaryFailure;
        }

        // Workers with no chunk yet are skipped: a null chunk position NPEs in the notification.
        for (Map.Entry<T, TableSnapshotWorker<P, T>> entry : activeWorkers.entrySet()) {
            if (completedThisRound.contains(entry.getKey())) {
                continue;
            }
            final TableSnapshotContext<T> workerContext = entry.getValue().getContext();
            if (workerContext.chunkEndPosititon() != null && workerContext.maximumKey().isPresent()) {
                notificationService.incrementalSnapshotNotificationService()
                        .notifyInProgress(workerContext, partition, offsetContext, entry.getValue().getTotalRowsRead());
            }
        }

        // Don't remove workers/buffers yet. sendParallelWindowEvents needs
        // to drain them first. Store the list for the NEXT round's start.
        parallelCoordinator.recordCompletedTables(completedThisRound);
    }

    private boolean isTableInvalid(P partition, OffsetContext offsetContext) {
        final TableId currentTableId = (TableId) context.currentDataCollectionId().getId();
        currentTable = databaseSchema.tableFor(currentTableId);
        if (currentTable == null) {
            LOGGER.info("Schema not found for table '{}', known tables {}. Will attempt to retrieve this schema",
                    currentTableId, databaseSchema.tableIds());
            try {
                retrieveAndRefreshSchema(currentTableId, partition, offsetContext);
                currentTable = databaseSchema.tableFor(currentTableId);
                if (currentTable == null) {
                    warnAndSkip(partition, offsetContext, UNKNOWN_SCHEMA,
                            "Schema retrieval failed to populate the schema as expected for %s".formatted(currentTableId), null);
                    return true;
                }
            }
            catch (Exception e) {
                warnAndSkip(partition, offsetContext, UNKNOWN_SCHEMA,
                        "Schema retrieval failed due to an exception for %s".formatted(currentTableId), e);
                return true;
            }
        }
        currentTable = chunkQueryBuilder.prepareTable(context, currentTable);
        if (chunkQueryBuilder.getQueryColumns(context, currentTable).isEmpty()) {
            warnAndSkip(partition, offsetContext, NO_PRIMARY_KEY,
                    "Incremental snapshot for table '%s' skipped because the table has no primary keys".formatted(currentTableId), null);
            return true;
        }
        return false;
    }

    /**
     * Whether a failed query leaves the JDBC transaction in a state that rejects every following statement
     * on the connection. Only PostgreSQL behaves that way; on the other connectors a rollback buys nothing
     * and can close resources still in use, such as DB2's open streaming result set, which is read through
     * this same connection.
     */
    protected boolean requiresRollbackAfterChunkFailure() {
        return false;
    }

    private void rollbackQuietly() {
        if (!requiresRollbackAfterChunkFailure()) {
            return;
        }
        try {
            jdbcConnection.rollback();
        }
        catch (SQLException e) {
            LOGGER.debug("Rollback failed (may be expected if autocommit is on or not connected)", e);
        }
    }

    private String currentDataCollectionIdOrUnknown() {
        final DataCollection<T> current = context.currentDataCollectionId();
        return current != null ? current.getId().toString() : "<unknown>";
    }

    /**
     * A non-transient connection error means the connection that ran the statement is unusable. When that is the
     * primary connection it is closed as before; when it is a pooled or on-demand connection the primary is left
     * alone and the caller discards the failing one on release. Returns whether the effective connection must be
     * discarded.
     */
    private boolean closeOrDiscardOnConnectionFailure(SQLException e, JdbcConnection effectiveConnection) {
        if (!(e instanceof SQLNonTransientConnectionException)) {
            return false;
        }
        if (effectiveConnection == null || effectiveConnection == jdbcConnection) {
            closeJdbcConnection();
            return false;
        }
        return true;
    }

    private void closeJdbcConnection() {
        try {
            LOGGER.info("Connection is being closed after Not recoverable SQL exception");
            jdbcConnection.close();
        }
        catch (SQLException ex) {
            LOGGER.error("Failed to close JDBC connection", ex);
        }
    }

    private void warnAndSkip(P partition, OffsetContext offsetContext, TableScanCompletionStatus status, String formattedReason, Throwable t) {
        if (t != null) {
            LOGGER.warn(formattedReason, t);
        }
        else {
            LOGGER.warn(formattedReason);
        }
        notificationService.incrementalSnapshotNotificationService()
                .notifyTableScanCompleted(context, partition, offsetContext, totalRowsScanned, status);
        nextDataCollection(partition, offsetContext);
    }

    private void retrieveAndRefreshSchema(TableId tableId, P partition, OffsetContext offsetContext) throws SQLException, InterruptedException {
        Table newTable = readSchemaForTable(tableId);

        // Create and dispatch schema change event
        createAndDispatchSchemaChangeEvent(newTable, partition, offsetContext, tableId);

        // Refresh schema and assign to current table
        databaseSchema.refresh(newTable);
        currentTable = newTable;
        LOGGER.info("Schema successfully read and dispatched for table '{}'", tableId);
    }

    /**
     * Verifies that in-memory representation of the table’s schema is up to date with the table's schema in the database.
     * <p>
     * Verification is a two step process:
     * <ol>
     * <li>Save table's schema from the database to the context
     * <li>Verify schema hasn't changed in the following window. If schema has changed repeat the process
     * </ol>
     * Two step process allows to wait for the connector to receive the DDL event in the binlog stream and update the in-memory representation of the table’s schema.
     * <p>
     * Verification is done at the beginning of the incremental snapshot and on every schema change during the snapshotting.
     */
    private boolean schemaHistoryIsUpToDate() {
        if (context.isSchemaVerificationPassed()) {
            return true;
        }
        verifySchemaUnchanged();
        return context.isSchemaVerificationPassed();
    }

    /**
     * Verifies that table's schema in the database has not changed since it was captured in the previous window
     */
    private void verifySchemaUnchanged() {
        Table tableSchemaInDatabase = readSchema();
        if (context.getSchema() != null) {
            context.setSchemaVerificationPassed(context.getSchema().equals(tableSchemaInDatabase));
        }
        context.setSchema(tableSchemaInDatabase);
    }

    private Table readSchema() {
        final String selectStatement = chunkQueryBuilder.buildChunkQuery(context, currentTable, 0, Optional.empty());
        LOGGER.debug("Reading schema for table '{}' using select statement: '{}'", currentTable.id(), selectStatement);

        try (PreparedStatement statement = chunkQueryBuilder.readTableChunkStatement(context, currentTable, selectStatement, jdbcConnection);
                ResultSet rs = statement.executeQuery()) {
            return getTable(rs);
        }
        catch (SQLException e) {
            throw new DebeziumException("Snapshotting of table " + currentTable.id() + " failed", e);
        }
    }

    private void nextDataCollection(P partition, OffsetContext offsetContext) {
        context.nextDataCollection();
        if (!context.snapshotRunning()) {
            progressListener.snapshotCompleted(partition);
            notificationService.incrementalSnapshotNotificationService().notifyCompleted(context, partition, offsetContext);
            context.unsetCorrelationId();
        }
    }

    @Override
    @SuppressWarnings("unchecked")
    public void addDataCollectionNamesToSnapshot(SignalPayload<P> signalPayload, SnapshotConfiguration snapshotConfiguration)
            throws InterruptedException {

        final OffsetContext offsetContext = signalPayload.offsetContext;
        final P partition = signalPayload.partition;
        final String correlationId = signalPayload.id;

        context = (IncrementalSnapshotContext<T>) offsetContext.getIncrementalSnapshotContext();
        boolean shouldReadChunk = !context.snapshotRunning();

        List<String> expandedDataCollectionIds = expandAndDedupeDataCollectionIds(snapshotConfiguration.getDataCollections());
        LOGGER.trace("Configured data collections {}", snapshotConfiguration.getDataCollections());
        LOGGER.trace("Expanded data collections {}", expandedDataCollectionIds);
        if (expandedDataCollectionIds.size() > snapshotConfiguration.getDataCollections().size()) {
            LOGGER.info("Data-collections to snapshot have been expanded from {} to {}", snapshotConfiguration.getDataCollections(), expandedDataCollectionIds);
        }

        final List<DataCollection<T>> newDataCollectionIds = context.addDataCollectionNamesToSnapshot(correlationId, expandedDataCollectionIds,
                snapshotConfiguration.getAdditionalConditions(),
                snapshotConfiguration.getSurrogateKey());

        validateSignalTableConfiguration(newDataCollectionIds);

        if (shouldReadChunk) {

            List<T> monitoredDataCollections = newDataCollectionIds.stream()
                    .map(DataCollection::getId).collect(Collectors.toList());
            LOGGER.trace("Monitored data collections {}", newDataCollectionIds);

            progressListener.snapshotStarted(partition);

            notificationService.incrementalSnapshotNotificationService().notifyStarted(context, partition, offsetContext);

            progressListener.monitoredDataCollectionsDetermined(partition, monitoredDataCollections);
            notificationService.incrementalSnapshotNotificationService().notifyDataCollectionsResolved(context, partition, offsetContext);

            if (parallelCoordinator != null) {
                LOGGER.info("Starting PARALLEL incremental snapshot for {} tables with {} worker threads",
                        newDataCollectionIds.size(), parallelCoordinator.getThreadCount());
                try {
                    parallelCoordinator.initializeTables(newDataCollectionIds, createWorkerFactory());
                }
                catch (SQLException e) {
                    throw new DebeziumException("Failed to open parallel snapshot connection pool on signal", e);
                }
            }
            readChunk(partition, offsetContext);
        }
    }

    private ParallelIncrementalSnapshotCoordinator.WorkerFactory<P, T> createWorkerFactory() {
        return (dc, buffer) -> new TableSnapshotWorker<>(
                new TableSnapshotContext<>(dc),
                connectorConfig,
                databaseSchema,
                chunkQueryBuilder,
                buffer,
                retryPolicy);
    }

    private synchronized void tryInitializeParallelCoordinator() {
        if (parallelCoordinator != null || parallelInitPermanentlyDisabled || parallelSnapshotThreads <= 1) {
            return;
        }
        if (!supportsParallelSnapshot()) {
            parallelInitPermanentlyDisabled = true;
            LOGGER.warn("Incremental snapshot multi-threading requested ({} threads) but not supported by {}. "
                    + "Parallel incremental snapshots are only supported by read-only snapshot implementations "
                    + "that provide dedicated snapshot connections. Running single-threaded.",
                    parallelSnapshotThreads, getClass().getSimpleName());
            return;
        }
        try {
            JdbcConnection testConnection = createSnapshotConnection();
            testConnection.close();
            this.parallelCoordinator = new ParallelIncrementalSnapshotCoordinator<>(
                    parallelSnapshotThreads, () -> createSnapshotConnection(),
                    connectorConfig.getLogicalName(),
                    connectorConfig.getIncrementalSnapshotPoolReleaseDelayMs());
            LOGGER.info("Incremental snapshot multi-threading enabled with {} threads", parallelSnapshotThreads);
        }
        catch (Exception e) {
            long now = System.currentTimeMillis();
            boolean shouldLog = (now - lastParallelInitAttemptMs) >= PARALLEL_INIT_RETRY_LOG_THROTTLE_MS;
            lastParallelInitAttemptMs = now;
            if (shouldLog) {
                LOGGER.error("Failed to initialize parallel incremental snapshot (snapshot.max.threads={}). "
                        + "Connector running single-threaded until init succeeds; will retry on next readChunk. "
                        + "Cause: {}: {}",
                        parallelSnapshotThreads, e.getClass().getSimpleName(), e.getMessage(), e);
            }
        }
    }

    /**
     * Validates that signal table configuration is appropriate for the tables being snapshotted.
     * For multi-database connectors with a single signal table, warns if tables from different
     * databases are being snapshotted.
     */
    protected void validateSignalTableConfiguration(List<DataCollection<T>> dataCollections) {

        if (connectorConfig.getSignalingDataCollectionIds().size() != 1) {
            // Either no signal tables or multiple signal tables configured - no validation needed
            return;
        }

        // This means that for multitask connector cross signaling is not permitted.
        String signalTableId = connectorConfig.getSignalingDataCollectionIds().get(0);
        Optional<String> signalDatabase = getDatabaseName(signalTableId);

        if (signalDatabase.isEmpty()) {
            return;
        }

        // Check if any data collection is from a different database than the signal table
        for (DataCollection<T> dataCollection : dataCollections) {
            Optional<String> targetDatabase = getDatabaseName(dataCollection.getId());
            if (targetDatabase.isPresent() && !targetDatabase.get().equals(signalDatabase.get())) {
                LOGGER.warn("Incremental snapshot for table '{}' in database '{}' is using signal table from database '{}'. " +
                        "This may result in incorrect partition/offset context in emitted events. " +
                        "For multi-database connectors, configure one signal table per database using a comma-separated list " +
                        "in 'signal.data.collection' property (e.g., 'db1.dbo.debezium_signal,db2.dbo.debezium_signal').",
                        dataCollection.getId(), targetDatabase, signalDatabase);
                return;
            }
        }
    }

    /**
     * Extract the database name from a data collection ID.
     * Default implementation handles TableId, subclasses may override.
     */
    protected Optional<String> getDatabaseName(Object dataCollectionId) {

        if (dataCollectionId instanceof io.debezium.relational.TableId tableId) {
            return Optional.ofNullable(tableId.catalog());
        }
        if (dataCollectionId instanceof String tableId) {
            return Optional.ofNullable(io.debezium.relational.TableId.parse(tableId).catalog());
        }

        return Optional.empty();
    }

    @Override
    @SuppressWarnings("unchecked")
    public void requestStopSnapshot(P partition, OffsetContext offsetContext, Map<String, Object> additionalData, List<String> dataCollectionIds) {
        context = (IncrementalSnapshotContext<T>) offsetContext.getIncrementalSnapshotContext();
        context.requestSnapshotStop(dataCollectionIds);
    }

    @SuppressWarnings("unchecked")
    private void checkAndProcessStopFlag(P partition, OffsetContext offsetContext) {
        context = (IncrementalSnapshotContext<T>) offsetContext.getIncrementalSnapshotContext();
        List<String> dataCollectionsToStop = context.getDataCollectionsToStop();
        if (dataCollectionsToStop.isEmpty()) {
            return;
        }
        LOGGER.trace("Stopping incremental snapshot with context {}", maybeRedactSensitiveData(context));
        if (!context.snapshotRunning()) {
            LOGGER.warn("No active incremental snapshot, stop ignored");
            context.unsetCorrelationId();
            return;
        }
        final List<String> expandedDataCollectionIds = expandAndDedupeDataCollectionIds(dataCollectionsToStop);
        final List<String> stopped = new ArrayList<>();
        LOGGER.info("Removing '{}' collections from incremental snapshot", expandedDataCollectionIds);
        // Iterate and remove any collections that are not current.
        // If current is marked for removal, delay that until after others have been removed.
        TableId stopCurrentTableId = null;
        for (String dataCollectionId : expandedDataCollectionIds) {
            final TableId collectionId = TableId.parse(dataCollectionId);
            if (parallelCoordinator != null) {
                parallelCoordinator.removeTable((T) collectionId);
            }
            if (currentTable != null && currentTable.id().equals(collectionId)) {
                stopCurrentTableId = currentTable.id();
            }
            else {
                if (context.removeDataCollectionFromSnapshot(dataCollectionId)) {
                    stopped.add(dataCollectionId);
                    LOGGER.info("Removed '{}' from incremental snapshot collection list.", collectionId);
                }
                else {
                    LOGGER.warn("Could not remove '{}', collection is not part of the incremental snapshot.", collectionId);
                }
            }
        }
        // If current is requested to stop, proceed with stopping it.
        if (stopCurrentTableId != null) {
            LOGGER.info("Removed current collection '{}' from incremental snapshot collection list.", stopCurrentTableId);
            tableScanCompleted(partition);
            stopped.add(stopCurrentTableId.identifier());
            context.nextDataCollection();
            // If snapshot has no more collections, abort; otherwise advance to the next collection.
            if (!context.snapshotRunning()) {
                LOGGER.info("Incremental snapshot has stopped.");
                progressListener.snapshotAborted(partition);
                notificationService.incrementalSnapshotNotificationService().notifyAborted(context, partition, offsetContext, stopped);
                context.unsetCorrelationId();
            }
            else {
                LOGGER.info("Advancing to next available collection in the incremental snapshot.");
            }
        }
        LOGGER.info("Removed collections from incremental snapshot: '{}'", stopped);
    }

    /**
     * Expands the string-based list of data collection ids if supplied using regex to a list of
     * all matching explicit data collection ids.
     */
    private List<String> expandAndDedupeDataCollectionIds(List<String> dataCollectionIds) {

        return dataCollectionIds
                .stream()
                .flatMap(this::expandDataCollectionId)
                .distinct()
                .collect(Collectors.toList());
    }

    /**
     * Expands a single, possibly regex-based, data collection id to the ids of the data collections it
     * matches. An id matching none may still be the literal id of a data collection, spelled in another
     * case than the declared one, so it is reported as the declared id of that data collection. Otherwise it
     * is kept as it is, as it may address a data collection the database schema does not know about.
     */
    private Stream<String> expandDataCollectionId(String dataCollectionId) {

        final Pattern pattern = Pattern.compile(dataCollectionId);
        final List<String> ids = databaseSchema
                .tableIds()
                .stream()
                .filter(tableId -> pattern.matcher(tableId.identifier()).matches())
                .map(this::toDeclaredIdentifier)
                .collect(Collectors.toList());
        return ids.isEmpty() ? Stream.of(toDeclaredIdentifier(dataCollectionId)) : ids.stream();
    }

    /**
     * Returns the declared id of the data collection a literal data collection id identifies, or the given id
     * as it is, if it identifies none. The id may as well be a regular expression that did not match any
     * data collection, which need not even parse as a table id. The id is parsed the way the connector parses
     * table ids, so that it has the parts the connector's own ids have, which the table filter evaluates.
     */
    private String toDeclaredIdentifier(String dataCollectionId) {

        try {
            final TableId tableId = TableId.parse(dataCollectionId, connectorConfig.useCatalogBeforeSchema());
            final Table table = tableId != null ? databaseSchema.tableFor(tableId) : null;
            return table != null ? table.id().identifier() : dataCollectionId;
        }
        catch (IllegalArgumentException e) {
            return dataCollectionId;
        }
    }

    /**
     * Returns the id of a data collection the way the database schema declares it. A connector whose data
     * collection ids are case-insensitive keys its schema by the lower-cased ids, while the tables keep the
     * case they were declared with. Only the declared id identifies the data collection in the snapshot
     * context, so it is the one an expanded id has to be reported as.
     */
    private String toDeclaredIdentifier(TableId tableId) {

        final Table table = databaseSchema.tableFor(tableId);
        return table != null ? table.id().identifier() : tableId.identifier();
    }

    /**
     * Dispatches the data change events for the records of a single table.
     */
    private boolean createDataEventsForTable(P partition, JdbcConnection connection) throws SQLException {
        long exportStart = clock.currentTimeInMillis();
        LOGGER.debug("Exporting data chunk from table '{}' (total {} tables)", currentTable.id(), context.dataCollectionsToBeSnapshottedCount());

        final String selectStatement = chunkQueryBuilder.buildChunkQuery(context, currentTable, context.currentDataCollectionId().getAdditionalCondition());
        LOGGER.debug("\t For table '{}' using select statement: '{}', key: '{}', maximum key: '{}'", currentTable.id(),
                selectStatement, context.chunkEndPosititon(), maybeRedactSensitiveData(context.maximumKey().get()));

        final TableSchema tableSchema = databaseSchema.schemaFor(currentTable.id());
        final T dataCollectionId = context.currentDataCollectionId().getId();
        final Map<Struct, Object[]> currentWindow = getWindowForDataCollection(dataCollectionId);

        try (PreparedStatement statement = chunkQueryBuilder.readTableChunkStatement(context, currentTable, selectStatement, connection);
                ResultSet rs = statement.executeQuery()) {
            if (checkSchemaChanges(rs)) {
                return false;
            }
            final ColumnUtils.ColumnArray columnArray = ColumnUtils.toArray(rs, currentTable);
            long rows = 0;
            Timer logTimer = getTableScanLogTimer();

            Object[] lastRow = null;
            Object[] firstRow = null;
            while (rs.next()) {
                rows++;
                final Object[] row = connection.rowToArray(currentTable, rs, columnArray);
                if (firstRow == null) {
                    firstRow = row;
                }
                final Struct keyStruct = tableSchema.keyFromColumnData(row);
                currentWindow.put(keyStruct, row);
                if (logTimer.expired()) {
                    long stop = clock.currentTimeInMillis();
                    LOGGER.debug("\t Exported {} records for table '{}' after {}", rows, currentTable.id(),
                            Strings.duration(stop - exportStart));
                    logTimer = getTableScanLogTimer();
                }
                lastRow = row;
            }
            final Object[] firstKey = keyFromRow(firstRow);
            final Object[] lastKey = keyFromRow(lastRow);
            if (context.isNonInitialChunk()) {
                progressListener.currentChunk(partition, context.currentChunkId(), firstKey, lastKey);
            }
            else {
                progressListener.currentChunk(partition, context.currentChunkId(), firstKey, lastKey, context.maximumKey().orElse(null));
            }
            context.nextChunkPosition(chunkQueryBuilder.resolveChunkEndPosition(context, currentTable, lastKey));
            if (lastRow != null) {
                LOGGER.debug("\t Next window will resume from {}", (Object) context.chunkEndPosititon());
            }

            LOGGER.debug("\t Finished exporting {} records for window of table table '{}'; total duration '{}'", rows,
                    currentTable.id(), Strings.duration(clock.currentTimeInMillis() - exportStart));
            incrementTableRowsScanned(partition, rows);
        }
        catch (SQLException e) {
            LOGGER.error("Snapshotting of table {} failed. Skipping it", currentTable.id(), e);
            throw e;
        }
        return true;
    }

    private boolean checkSchemaChanges(ResultSet rs) throws SQLException {
        if (!connectorConfig.isIncrementalSnapshotSchemaChangesEnabled()) {
            return false;
        }
        Table schema = getTable(rs);
        if (!schema.equals(context.getSchema())) {
            context.setSchemaVerificationPassed(false);
            Table oldSchema = context.getSchema();
            context.setSchema(schema);
            LOGGER.info("Schema has changed during the incremental snapshot: Old Schema: {} New Schema: {}", oldSchema, schema);
            return true;
        }
        return false;
    }

    private Table getTable(ResultSet rs) throws SQLException {
        final RelationalMetadataFactory metadataFactory = connectorConfig.getRelationalMetadataFactory();
        final ResultSetMetaData metaData = rs.getMetaData();
        List<Column> columns = new ArrayList<>();
        for (int i = 1; i <= metaData.getColumnCount(); i++) {
            Column column = metadataFactory.columnEditor()
                    .name(metaData.getColumnName(i))
                    .jdbcType(metaData.getColumnType(i))
                    .type(metaData.getColumnTypeName(i))
                    .optional(metaData.isNullable(i) > 0)
                    .length(metaData.getPrecision(i))
                    .scale(metaData.getScale(i))
                    .create();
            columns.add(column);
        }
        Collections.sort(columns);
        return metadataFactory.tableEditor()
                .tableId(currentTable.id())
                .addColumns(columns)
                .create();
    }

    /**
     * Resolves the best-effort total number of rows the incremental snapshot will scan for the current table.
     * <p>
     * When no row filter is present and the connector exposes a positive metadata estimate, the (constant-time)
     * estimate is used; otherwise a bounded exact {@code COUNT(1)} (rows with key {@code <= maximumKey}) is used. A
     * non-positive estimate (e.g. a table that has never been analyzed, whose statistics report zero rows) is treated
     * as unavailable so the exact count is used instead of reporting a misleading total for a populated table. Any
     * failure resolves to {@link OptionalLong#empty()} so the snapshot is neither failed nor slowed and the per-table
     * progress fields are simply omitted.
     * <p>
     * The estimate is best-effort: when it is used it may differ from the number of rows actually scanned (statistics
     * lag, or rows inserted after the snapshot's {@code maximumKey} was fixed), so the derived progress can settle
     * slightly short of, or reach, 100% before the scan truly completes. It never reports more than 100%.
     */
    protected OptionalLong resolveTotalRowCount(Table table, Optional<String> additionalCondition, Object[] maximumKey) {
        try {
            if (additionalCondition.isEmpty()) {
                final OptionalLong estimate = chunkQueryBuilder.estimateRowCount(context, table);
                if (estimate.isPresent() && estimate.getAsLong() > 0) {
                    return estimate;
                }
            }
            return chunkQueryBuilder.countRows(context, table, additionalCondition, maximumKey);
        }
        catch (RuntimeException e) {
            LOGGER.warn("Unable to resolve total row count for table '{}' during incremental snapshot; per-table progress will be omitted", table.id(), e);
            return OptionalLong.empty();
        }
    }

    private void incrementTableRowsScanned(P partition, long rows) {
        totalRowsScanned += rows;
        progressListener.rowsScanned(partition, currentTable.id(), totalRowsScanned);
    }

    private void tableScanCompleted(P partition) {
        progressListener.dataCollectionSnapshotCompleted(partition, currentTable.id(), totalRowsScanned);
        totalRowsScanned = 0;
        // Reset chunk/table information in metrics
        progressListener.currentChunk(partition, null, null, null, null);
    }

    private Timer getTableScanLogTimer() {
        return Threads.timer(clock, RelationalSnapshotChangeEventSource.LOG_INTERVAL);
    }

    private Object[] keyFromRow(Object[] row) {
        if (row == null) {
            return null;
        }
        final List<Column> keyColumns = chunkQueryBuilder.getQueryColumns(context, currentTable);
        final Object[] key = new Object[keyColumns.size()];
        for (int i = 0; i < keyColumns.size(); i++) {
            key[i] = unwrapKeyValue(row[keyColumns.get(i).position() - 1]);
        }
        return key;
    }

    @SuppressWarnings("unchecked")
    static Object unwrapKeyValue(Object fieldValue) {
        if (fieldValue instanceof SpecialValueDecimal specialValueDecimal) {
            final Optional<BigDecimal> decimalValue = specialValueDecimal.getDecimalValue();
            if (decimalValue.isPresent()) {
                return decimalValue.get();
            }
            // NaN and the infinities have no BigDecimal form: getWrappedValue() would degrade them to null,
            // which the chunk query cannot bind. Their double form stays bindable and PostgreSQL orders it
            // consistently with the numeric column (NaN above everything).
            return specialValueDecimal.toDouble();
        }
        return fieldValue instanceof ValueWrapper<?> ? ((ValueWrapper<Object>) fieldValue).getWrappedValue() : fieldValue;
    }

    protected void setContext(IncrementalSnapshotContext<T> context) {
        this.context = context;
    }

    protected void preIncrementalSnapshotStart() {
        // no-op
    }

    protected void preReadChunk(IncrementalSnapshotContext<T> context) {
        LOGGER.trace("Pre read chunk - checking database connection");

        try {
            retryPolicy.executeWithRetry(
                    () -> {
                        if (!jdbcConnection.isValid()) {
                            LOGGER.debug("Database connection not valid, reconnecting...");
                            jdbcConnection.connect();
                        }
                        return null;
                    },
                    "preReadChunk connection validation");
        }
        catch (SQLException e) {
            throw new DebeziumException("Database error while checking jdbcConnection in preReadChunk after retries", e);
        }
    }

    protected void postReadChunk(IncrementalSnapshotContext<T> context) {
        // no-op
    }

    protected void postIncrementalSnapshotCompleted() {
        if (parallelCoordinator != null) {
            parallelCoordinator.scheduleReleaseIfNotPending();
        }
    }

    @Override
    public void close() {
        if (parallelCoordinator != null) {
            LOGGER.info("Shutting down parallel incremental snapshot coordinator");
            parallelCoordinator.shutdown();
        }
    }

    protected boolean validateRestoredContext(IncrementalSnapshotContext<T> context) {
        if (context.dataCollectionsToBeSnapshottedCount() == 0) {
            LOGGER.warn("No data collections to snapshot in restored context");
            return false;
        }
        LOGGER.info("Restored incremental snapshot context validated. Tables to snapshot: {}",
                context.dataCollectionsToBeSnapshottedCount());
        return true;
    }

    protected Table refreshTableSchema(Table table) throws SQLException {
        // default behavior is to simply return the existing table with no refresh
        // this allows connectors that may require a schema refresh to trigger it, such as PostgreSQL
        // since schema changes are not emitted as change events in the same way that they are for
        // connectors like MySQL or Oracle
        return table;
    }

    /**
     * Reads the schema for the specified table ID.
     * This method can be overridden if custom schema retrieval logic is required.
     */
    protected Table readSchemaForTable(TableId tableId) throws SQLException {
        Tables tempTables = new Tables(false, connectorConfig.getRelationalMetadataFactory());
        try {
            jdbcConnection.readSchema(
                    tempTables,
                    null,
                    tableId.schema(),
                    Tables.TableFilter.fromPredicate(id -> id.equals(tableId)),
                    null,
                    false);
        }
        catch (SQLException e) {
            LOGGER.error("SQL error while reading schema for table '{}'", tableId, e);
            throw new DebeziumException(e);
        }

        Table newTable = tempTables.forTable(tableId);
        if (newTable == null) {
            throw new DebeziumException("Failed to populate table with schema for " + tableId);
        }
        return newTable;
    }

    /**
     * Creates and dispatches a schema change event for the given table.
     * This method can be overridden if custom event creation or dispatching is required.
     */
    @SuppressWarnings("unchecked")
    protected void createAndDispatchSchemaChangeEvent(Table newTable, P partition, OffsetContext offsetContext, TableId tableId)
            throws SQLException {
        SchemaChangeEvent schemaChangeEvent = SchemaChangeEvent.ofCreate(
                partition,
                offsetContext,
                newTable.id().catalog(),
                newTable.id().schema(),
                getTableDDL(tableId),
                newTable,
                true);

        try {
            dispatcher.dispatchSchemaChangeEvent(
                    partition,
                    offsetContext,
                    (T) tableId,
                    receiver -> {
                        try {
                            receiver.schemaChangeEvent(schemaChangeEvent);
                        }
                        catch (Exception e) {
                            throw new DebeziumException("Error dispatching schema change for table " + tableId, e);
                        }
                    });
        }
        catch (InterruptedException e) {
            LOGGER.error("Processing interrupted for table '{}'", tableId);
            throw new DebeziumException(e);
        }
    }

    protected String getTableDDL(TableId tableId) throws SQLException {
        // default behavior is to return a null value, this allows connectors that require DDL
        // for a schemaChangeEvent to implement this, such as Oracle
        return null;
    }
}
