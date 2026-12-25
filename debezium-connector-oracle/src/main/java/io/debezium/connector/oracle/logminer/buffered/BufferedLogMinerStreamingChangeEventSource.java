/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.buffered;

import java.math.BigInteger;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.DebeziumException;
import io.debezium.annotation.VisibleForTesting;
import io.debezium.config.Configuration;
import io.debezium.connector.oracle.OracleConnection;
import io.debezium.connector.oracle.OracleConnectorConfig;
import io.debezium.connector.oracle.OracleDatabaseSchema;
import io.debezium.connector.oracle.OraclePartition;
import io.debezium.connector.oracle.Scn;
import io.debezium.connector.oracle.jdbc.OracleConnectionFactory;
import io.debezium.connector.oracle.logminer.AbstractLogMinerStreamingChangeEventSource;
import io.debezium.connector.oracle.logminer.LogFile;
import io.debezium.connector.oracle.logminer.LogMinerChangeRecordEmitter;
import io.debezium.connector.oracle.logminer.LogMinerStreamingChangeEventSourceMetrics;
import io.debezium.connector.oracle.logminer.SqlUtils;
import io.debezium.connector.oracle.logminer.StatementGroupCommitConsumer;
import io.debezium.connector.oracle.logminer.StatementGroupCommitConsumer.SequenceSource;
import io.debezium.connector.oracle.logminer.buffered.ehcache.EhcacheCacheProvider;
import io.debezium.connector.oracle.logminer.buffered.infinispan.EmbeddedInfinispanCacheProvider;
import io.debezium.connector.oracle.logminer.buffered.infinispan.RemoteInfinispanCacheProvider;
import io.debezium.connector.oracle.logminer.buffered.memory.MemoryCacheProvider;
import io.debezium.connector.oracle.logminer.events.DmlEvent;
import io.debezium.connector.oracle.logminer.events.EventType;
import io.debezium.connector.oracle.logminer.events.LogMinerEvent;
import io.debezium.connector.oracle.logminer.events.LogMinerEventRow;
import io.debezium.connector.oracle.logminer.events.LogMinerRedoEvent;
import io.debezium.connector.oracle.logminer.events.RedoSqlDmlEvent;
import io.debezium.connector.oracle.logminer.events.TruncateEvent;
import io.debezium.connector.oracle.logminer.logwriter.LogWriterFlushStrategy;
import io.debezium.data.Envelope;
import io.debezium.pipeline.ErrorHandler;
import io.debezium.pipeline.EventDispatcher;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import io.debezium.util.Clock;
import io.debezium.util.Loggings;
import io.debezium.util.Stopwatch;
import io.debezium.util.Strings;

/**
 * An implementation of {@link AbstractLogMinerStreamingChangeEventSource} to read changes from LogMiner
 * using uncommitted mode paired with heap and off-heap caches for in-flight transaction storage.
 * <p>
 * The event handler loop is executed in a separate executor.
 */
public class BufferedLogMinerStreamingChangeEventSource extends AbstractLogMinerStreamingChangeEventSource {

    private static final Logger LOGGER = LoggerFactory.getLogger(BufferedLogMinerStreamingChangeEventSource.class);
    private static final Logger ABANDONED_DETAILS_LOGGER = LoggerFactory.getLogger(LOGGER.getName() + ".AbandonedDetails");
    private static final Logger WINDOW_ADVANCED = LoggerFactory.getLogger(LOGGER.getName() + ".WindowAdvanced");

    private static final String NO_SEQUENCE_TRX_ID_SUFFIX = "ffffffff";
    private static final int ORACLE_TRANSACTION_ID_PREFIX_LENGTH = 8;
    private static final String NO_TRANSACTION_ID = "0000000000000000";

    private final String queryString;
    private final CacheProvider cacheProvider;

    private Instant lastProcessedScnChangeTime = null;
    private Scn lastProcessedScn = Scn.NULL;
    private Scn lastLoggedWindowAdvanceScn = Scn.NULL;

    /**
     * The SCN up to which the last mining iteration processed every event. Every transaction that
     * committed at or before it has been emitted or is otherwise handled.
     */
    private Scn processedUpToScn = Scn.NULL;

    /**
     * How often a deferred blocking snapshot is logged again while streaming catches up.
     */
    private static final Duration BLOCKING_SNAPSHOT_DEFERRAL_LOG_INTERVAL = Duration.ofMinutes(5);

    /**
     * When the requested blocking snapshot was first deferred, or {@code null} when none is deferred.
     */
    private Instant blockingSnapshotDeferredSince = null;

    /**
     * When the deferral of the requested blocking snapshot was last logged.
     */
    private Instant blockingSnapshotDeferralLoggedAt = null;

    private final Map<String, DeferredTransaction> deferredTransactions = new HashMap<>();

    // The mining pass in progress, which a pass that fails part-way discards
    private final MiningPass miningPass = new MiningPass();

    /**
     * Lightweight metadata record for a deferred transaction that has not yet emitted any DML events.
     */
    private record DeferredTransaction(String transactionId, Scn startScn, Instant changeTime,
            String userName, String clientId, int redoThreadId) {
    }

    private record MatchedTransaction(String transactionId, Scn startScn, Instant changeTime, boolean deferred) {
    }

    private Transaction createTransaction(DeferredTransaction deferredTransaction) {
        return new Transaction(
                deferredTransaction.transactionId(),
                deferredTransaction.startScn(),
                deferredTransaction.changeTime(),
                deferredTransaction.userName(),
                deferredTransaction.redoThreadId(),
                deferredTransaction.clientId());
    }

    public BufferedLogMinerStreamingChangeEventSource(OracleConnectorConfig connectorConfig,
                                                      OracleConnectionFactory connectionFactory,
                                                      EventDispatcher<OraclePartition, TableId> dispatcher,
                                                      ErrorHandler errorHandler,
                                                      Clock clock,
                                                      OracleDatabaseSchema schema,
                                                      Configuration jdbcConfig,
                                                      LogMinerStreamingChangeEventSourceMetrics streamingMetrics) {
        super(connectorConfig, connectionFactory, dispatcher, errorHandler, clock, schema, jdbcConfig, streamingMetrics);

        this.queryString = new BufferedLogMinerQueryBuilder(connectorConfig).getQuery();
        this.cacheProvider = createCacheProvider(connectorConfig);
    }

    @Override
    protected void executeLogMiningStreaming() throws Exception {

        try (LogWriterFlushStrategy flushStrategy = resolveFlushStrategy()) {

            Scn sessionStartScn = getOffsetContext().getScn();
            Scn sessionEndScn = Scn.NULL;
            Scn readScn = sessionStartScn;

            Stopwatch watch = Stopwatch.accumulating().start();
            int miningStartAttempts = 1;

            boolean needsNewSession = true; // first session always starts a new session
            boolean dictionaryWritten = false; // tracks if data dictionary is written to logs
            boolean sessionActive = false;
            boolean needsConnectionRestart = false;

            while (getContext().isRunning()) {

                // Execute pending synchronous signals now that no batch is being processed
                getEventDispatcher().processSynchronousSignals();

                // Check if we should break when using archive log only mode
                if (getConfig().isArchiveLogOnlyMode()) {
                    if (waitForRangeAvailabilityInArchiveLogs(sessionStartScn, sessionEndScn)) {
                        break;
                    }
                }

                final Instant batchStartTime = Instant.now();
                updateDatabaseTimeDifference();

                if (sessionActive && !needsNewSession) {
                    boolean timeout = isMiningSessionRestartRequired(watch);
                    boolean logSwitch = !timeout && checkLogSwitchOccurredAndUpdate();
                    if (timeout || logSwitch) {
                        endMiningSession();
                        sessionActive = false;
                        needsNewSession = true;
                        dictionaryWritten = false;
                        needsConnectionRestart = getConfig().isLogMiningRestartConnection();
                        watch = Stopwatch.accumulating().start();
                    }
                }

                if (needsNewSession && isUsingCatalogInRedoStrategy() && !dictionaryWritten) {
                    getLogMinerContext().writeDataDictionaryToRedoLogs();
                    dictionaryWritten = true;
                }

                Scn currentScn = getCurrentScn();
                getMetrics().setCurrentScn(currentScn);

                sessionEndScn = calculateUpperBounds(readScn, currentScn);
                if (sessionEndScn.isNull()) {
                    LOGGER.debug("Requested delay of mining by one iteration");
                    pauseBetweenMiningSessions();
                    continue;
                }

                flushStrategy.flush(getCurrentScn());

                sessionEndScn = collectLogsAndFinalUpperBoundary(sessionStartScn, sessionEndScn);
                if (!needsNewSession && hasSessionLogFilesChanged()) {
                    endMiningSession();
                    needsNewSession = true;
                }

                if (needsNewSession) {
                    if (needsConnectionRestart) {
                        prepareJdbcConnection(true);
                        needsConnectionRestart = false;
                    }
                    applyLogsToSession();
                    needsNewSession = false;
                    sessionActive = true;
                }

                if (startMiningSession(sessionStartScn, sessionEndScn, miningStartAttempts)) {
                    miningStartAttempts = 1;

                    final ProcessResult result = process(readScn, sessionEndScn);
                    LOGGER.debug("ProcessResult MineStartScn={} ReadStartScn={}", result.miningSessionStartScn(), result.readStartScn());

                    if (!result.miningSessionStartScn.equals(sessionStartScn)) {
                        sessionStartScn = result.miningSessionStartScn;
                    }

                    readScn = result.readStartScn();

                    if (isMiningPassIncomplete()) {
                        // A mined log changed while it was read, so its replacement is collected for a new session
                        endMiningSession();
                        needsNewSession = true;
                    }

                    getMetrics().setLastBatchProcessingDuration(Duration.between(batchStartTime, Instant.now()));
                }
                else {
                    miningStartAttempts++;
                }

                captureJdbcSessionMemoryStatistics();

                pauseBetweenMiningSessions();

                if (getContext().isPaused()) {
                    executeBlockingSnapshotAtProcessedPosition();
                }
            }
        }
    }

    /**
     * Pauses streaming for a blocking snapshot. The snapshot reads tables as of the SCN from
     * {@link #resolveBlockingSnapshotScn(Scn, Scn, Scn, Scn)}, rather than as of the offset SCN, which
     * in-progress transactions hold back. Changes committed between the two have already been emitted
     * by streaming, so reading as of the offset SCN would leave them out of the snapshot. The offset
     * SCN itself is not changed, as it is the position that streaming must restart from to rebuild
     * the in-progress transactions.
     * <p>
     * When no SCN can be resolved yet, the pause is deferred to the end of a later iteration.
     *
     * @throws InterruptedException if the thread is interrupted
     */
    private void executeBlockingSnapshotAtProcessedPosition() throws InterruptedException {
        final Scn offsetScn = getOffsetContext().getScn();
        final Scn maxCheckpointScn = getOffsetContext().getCommitScn().getMaxCheckpointScn();
        final Scn initialSnapshotScn = getOffsetContext().getSnapshotScn();
        final Scn snapshotScn = resolveBlockingSnapshotScn(processedUpToScn, offsetScn, maxCheckpointScn, initialSnapshotScn);
        if (snapshotScn.isNull()) {
            logBlockingSnapshotDeferral(getBlockingSnapshotCatchUpScn(maxCheckpointScn, initialSnapshotScn), offsetScn);
            return;
        }
        blockingSnapshotDeferredSince = null;
        blockingSnapshotDeferralLoggedAt = null;
        LOGGER.info("The blocking snapshot reads tables as of SCN {} (processed position SCN {}, offset SCN {}).",
                snapshotScn, processedUpToScn, offsetScn);
        getOffsetContext().setBlockingSnapshotScn(snapshotScn);
        try {
            executeBlockingSnapshot();
        }
        finally {
            getOffsetContext().setBlockingSnapshotScn(null);
        }
    }

    /**
     * Logs that the requested blocking snapshot is deferred: at INFO when the deferral starts, then at
     * WARN every {@link #BLOCKING_SNAPSHOT_DEFERRAL_LOG_INTERVAL} while it lasts.
     *
     * @param catchUpScn the SCN that streaming must reach before the snapshot can run
     * @param offsetScn the offset SCN
     */
    private void logBlockingSnapshotDeferral(Scn catchUpScn, Scn offsetScn) {
        final Instant now = Instant.now();
        if (blockingSnapshotDeferredSince == null) {
            blockingSnapshotDeferredSince = now;
            blockingSnapshotDeferralLoggedAt = now;
            LOGGER.info("The blocking snapshot is deferred until streaming has caught up to SCN {} " +
                    "(processed position SCN {}, offset SCN {}).", catchUpScn, processedUpToScn, offsetScn);
        }
        else if (Duration.between(blockingSnapshotDeferralLoggedAt, now).compareTo(BLOCKING_SNAPSHOT_DEFERRAL_LOG_INTERVAL) >= 0) {
            blockingSnapshotDeferralLoggedAt = now;
            LOGGER.warn("The blocking snapshot is still deferred after {} minutes, until streaming has caught up to SCN {} " +
                    "(processed position SCN {}, offset SCN {}).",
                    Duration.between(blockingSnapshotDeferredSince, now).toMinutes(), catchUpScn, processedUpToScn, offsetScn);
        }
    }

    /**
     * Resolves the SCN that a blocking snapshot reads tables at: the position that streaming has
     * processed, or the offset SCN while no mining iteration has processed rows yet, once that
     * position has caught up to {@link #getBlockingSnapshotCatchUpScn(Scn, Scn)}.
     * <p>
     * Every commit at or below the processed position has been processed in the current run: either
     * emitted, or skipped because it was emitted before a restart or is part of the initial snapshot.
     * So no commit at or below the snapshot SCN is emitted after the snapshot. Every commit at or
     * below the offset SCN has been emitted, provided the offset SCN is at or above the highest
     * checkpoint SCN.
     * <p>
     * Below the catch-up SCN, streaming skips commits that a snapshot at that position would leave
     * out. After a restart, streaming reads again from the offset SCN, and while it catches up, its
     * position is below commits that it emitted before the restart. After an initial snapshot that
     * captured in-progress transactions, streaming starts below the initial snapshot SCN and skips
     * the commits below it, which the initial snapshot contains. In both cases the blocking snapshot
     * waits until streaming has caught up. In normal running the processed position is always at or
     * above the catch-up SCN.
     *
     * @param processedUpToScn the position streaming has processed, may be {@link Scn#NULL}
     * @param offsetScn the offset SCN, may be {@link Scn#NULL}
     * @param maxCheckpointScn the highest checkpoint SCN across all redo threads in the offsets, may be {@link Scn#NULL}
     * @param initialSnapshotScn the SCN of the initial snapshot in the offsets, may be {@link Scn#NULL}
     * @return the snapshot SCN, or {@link Scn#NULL} when the snapshot must wait
     */
    @VisibleForTesting
    static Scn resolveBlockingSnapshotScn(Scn processedUpToScn, Scn offsetScn, Scn maxCheckpointScn, Scn initialSnapshotScn) {
        final Scn position = isKnown(processedUpToScn) ? processedUpToScn : offsetScn;
        if (!isKnown(position)) {
            return Scn.NULL;
        }
        final Scn catchUpScn = getBlockingSnapshotCatchUpScn(maxCheckpointScn, initialSnapshotScn);
        if (!catchUpScn.isNull() && position.compareTo(catchUpScn) < 0) {
            return Scn.NULL;
        }
        return position;
    }

    /**
     * Returns the SCN that streaming must reach before a blocking snapshot can read tables: the higher
     * of the highest checkpoint SCN and the initial snapshot SCN.
     *
     * @param maxCheckpointScn the highest checkpoint SCN across all redo threads in the offsets, may be {@link Scn#NULL}
     * @param initialSnapshotScn the SCN of the initial snapshot in the offsets, may be {@link Scn#NULL}
     * @return the catch-up SCN, or {@link Scn#NULL} when neither is known
     */
    @VisibleForTesting
    static Scn getBlockingSnapshotCatchUpScn(Scn maxCheckpointScn, Scn initialSnapshotScn) {
        if (!isKnown(maxCheckpointScn)) {
            return isKnown(initialSnapshotScn) ? initialSnapshotScn : Scn.NULL;
        }
        if (!isKnown(initialSnapshotScn)) {
            return maxCheckpointScn;
        }
        return maxCheckpointScn.compareTo(initialSnapshotScn) >= 0 ? maxCheckpointScn : initialSnapshotScn;
    }

    private static boolean isKnown(Scn scn) {
        return scn != null && !scn.isNull();
    }

    @Override
    public void close() {
        try {
            cacheProvider.close();
        }
        catch (Exception e) {
            LOGGER.warn("Failed to gracefully shutdown the cache provider", e);
        }
    }

    /**
     * Check whether the log mining starting log position between the previous and last mining steps has
     * put the connector reading from a new log across all redo threads.
     *
     * @param lastSessionStartScn the previous batch's mining session start position
     * @param lastBatchResult the current batch's mining session start position
     * @return {@code true} if the two SCNs refer to different sets of logs, or {@code false} if they're identical
     */
    private boolean hasLogMiningStartingLogChanged(Scn lastSessionStartScn, ProcessResult lastBatchResult) {
        // DBZ-9680
        //
        // To avoid excessive session restarts when restart connection is enabled, we need to
        // compare the last iteration and the next iteration logs and to indicate whether the
        // Start SCN for these two iterations are in the same log or not. If the logs are not
        // the same, we must enforce a restart.
        //
        // In addition, this also adds stability to when session restart is not enabled, as
        // the connector will attempt to reuse the same session more often.
        //
        final List<LogFile> logsWithLastMiningStartPosition = getCurrentLogFiles().stream()
                .filter(log -> log.isScnInLogFileRange(lastSessionStartScn))
                .toList();

        final List<LogFile> logsWithNextMiningStartPosition = getCurrentLogFiles().stream()
                .filter(log -> log.isScnInLogFileRange(lastBatchResult.miningSessionStartScn))
                .toList();

        return !logsWithLastMiningStartPosition.equals(logsWithNextMiningStartPosition);
    }

    private CacheProvider createCacheProvider(OracleConnectorConfig connectorConfig) {
        return switch (connectorConfig.getLogMiningBufferType()) {
            case MEMORY -> new MemoryCacheProvider(connectorConfig);
            case INFINISPAN_EMBEDDED -> new EmbeddedInfinispanCacheProvider(connectorConfig);
            case INFINISPAN_REMOTE -> new RemoteInfinispanCacheProvider(connectorConfig);
            case EHCACHE -> new EhcacheCacheProvider(connectorConfig);
        };
    }

    @VisibleForTesting
    protected ProcessResult process(Scn startScn, Scn endScn) throws SQLException, InterruptedException {
        getBatchMetrics().reset();

        try (PreparedStatement statement = createQueryStatement()) {
            LOGGER.debug("Fetching results for SCN [{}, {}]", startScn, endScn);
            statement.setFetchSize(getConfig().getQueryFetchSize());
            statement.setFetchDirection(ResultSet.FETCH_FORWARD);

            statement.setString(1, startScn.toString());
            statement.setString(2, endScn.toString());

            getMetrics().setLastMiningFetchRange(startScn, endScn);

            miningPass.begin();
            executeAndProcessQuery(statement);
            if (miningPass.isDiscarded()) {
                // Nothing of the pass remains, so the next pass reads the same range again
                LOGGER.debug("The mining pass for SCN [{}, {}] was discarded and is read again.", startScn, endScn);
                return new ProcessResult(getLogMinerContext().getCurrentSessionStartScn(), startScn);
            }
            miningPass.complete();

            logPendingTransactions();

            final ProcessResult result = calculateNewStartScn(startScn, endScn, getOffsetContext().getCommitScn().getMaxCheckpointScn());
            getOffsetContext().removeSnapshotPendingTransactionsIfSnapshotScnReached();

            // Only a transaction that ended at or after the next read position can be mined again
            if (!result.readStartScn().isNull()) {
                getTransactionCache().removeProcessedTransactionsBefore(result.readStartScn());
            }

            dispatchHeartbeatEvent();

            return result;
        }
    }

    @Override
    protected void discardMiningPass() {
        miningPass.discard();
    }

    @VisibleForTesting
    protected LogMinerTransactionCache getTransactionCache() {
        return cacheProvider.getTransactionCache();
    }

    private boolean isNoTransactionId(String transactionId) {
        return NO_TRANSACTION_ID.equals(transactionId);
    }

    private boolean isRecentlyProcessed(String transactionId) {
        return getTransactionCache().isTransactionProcessed(transactionId);
    }

    private int getTransactionEventCount(Transaction transaction) {
        return getTransactionCache().getTransactionEventCount(transaction);
    }

    @VisibleForTesting
    protected PreparedStatement createQueryStatement() throws SQLException {
        final PreparedStatement statement = getStreamingConnection().connection()
                .prepareStatement(queryString,
                        ResultSet.TYPE_FORWARD_ONLY,
                        ResultSet.CONCUR_READ_ONLY,
                        ResultSet.HOLD_CURSORS_OVER_COMMIT);
        statement.setQueryTimeout((int) getStreamingConnection().config().getQueryTimeout().toSeconds());
        return statement;
    }

    @Override
    protected void preProcessEvent(LogMinerEventRow event) {
        super.preProcessEvent(event);

        if (!EventType.MISSING_SCN.equals(event.getEventType())) {
            lastProcessedScn = event.getScn();
            lastProcessedScnChangeTime = event.getChangeTime();
        }
    }

    @Override
    protected boolean isEventSkipped(LogMinerEventRow event) {
        if (super.isEventSkipped(event)) {
            return true;
        }

        // Check whether the row has a table reference and if so, is the reference included by the filter.
        // If the reference isn't included, the row will be skipped entirely.
        if (event.getTableId() != null) {
            if (LogWriterFlushStrategy.isFlushTable(event.getTableId(), getConfig().getJdbcConfig().getUser(), getConfig().getLogMiningFlushTableName())) {
                LOGGER.trace("Skipped change associated with flush table '{}'", event.getTableId());
                return true;
            }

            // DDL events get filtered inside the DDL handler
            // We do the non-DDL ones here to cover multiple switch handlers in one place.
            if (isNonSchemaChangeEventSkipped(event)) {
                return true;
            }
        }

        final Transaction transaction = getTransactionCache().getTransaction(event.getTransactionId());
        if (transaction != null && isTransactionOverEventThreshold(transaction)) {
            abandonTransactionOverEventThreshold(transaction);
            return true;
        }

        return false;
    }

    /**
     * Stores an {@code INTERNAL} row, or an unnamed operation 118, with its transaction. The row is never dispatched:
     * when the transaction commits, {@link PartialRollbackFilter} decides which of these rows an undo reads, so nothing
     * is judged here. A row of a transaction the buffer does not hold is dropped, and no transaction is created for one.
     */
    @Override
    protected void handleInternalEvent(LogMinerEventRow event) throws InterruptedException {
        if (getConfig().isLogMiningIncludeInternalEvents() && getTransactionCache().containsTransaction(event.getTransactionId())) {
            enqueueEvent(event, new LogMinerRedoEvent(event));
        }
    }

    @Override
    protected void handleRowEvent(LogMinerEventRow event) throws InterruptedException {
        switch (event.getEventType()) {
            case INSERT, UPDATE, DELETE -> {
                if (event.isRollbackFlag()) {
                    // Stored as is, it marks where the undo of the transaction's earlier changes ends
                    enqueueEvent(event, new LogMinerRedoEvent(event));
                }
                else if (Strings.isNullOrBlank(event.getRedoSql())) {
                    LOGGER.trace("Data event in transaction {} with SCN {} has empty redo SQL: {}",
                            event.getTransactionId(), event.getScn(), Loggings.maybeRedactSensitiveData(event));
                }
                else {
                    storeForCommit(event);
                }
            }
            case LOB_WRITE, EXTENDED_STRING_WRITE -> {
                if (getConfig().isLobEnabled() && !Strings.isNullOrEmpty(event.getRedoSql())) {
                    storeForCommit(event);
                }
            }
            default -> {
                if (getConfig().isLobEnabled()) {
                    storeForCommit(event);
                }
            }
        }
    }

    /**
     * Stores the mined row with its transaction, unparsed. It is parsed when the transaction commits, so that a
     * transaction that rolls back, or that is discarded because it was already handled, is never parsed.
     *
     * @param event the mined row, should not be {@code null}
     * @throws InterruptedException if the thread is interrupted
     */
    private void storeForCommit(LogMinerEventRow event) throws InterruptedException {
        enqueueEvent(event, new LogMinerRedoEvent(event));
    }

    /**
     * Returns whether the stored event is a schema change, which is applied when its transaction commits.
     *
     * @param event the stored event, should not be {@code null}
     * @return true if the event is a stored schema change, false otherwise
     */
    private static boolean isStoredSchemaChange(LogMinerEvent event) {
        return event instanceof LogMinerRedoEvent && event.getEventType() == EventType.DDL;
    }

    /**
     * Parses a stored row when its transaction commits, with the same row handlers that parse a row while mining.
     *
     * @param event the stored row, should not be {@code null}
     * @param transactionId the transaction identifier
     * @param receiver receives the parsed events, should not be {@code null}
     * @throws InterruptedException if the thread is interrupted
     */
    private void resolveAtCommit(LogMinerRedoEvent event, String transactionId, RowEventReceiver receiver) throws InterruptedException {
        final LogMinerEventRow row = LogMinerEventRow.fromRedoEvent(event, transactionId);
        try {
            resolveRowEvent(row, receiver);
        }
        catch (SQLException e) {
            throw new DebeziumException("Failed to parse the " + row.getEventType() + " event with SCN " + row.getScn() + " at commit", e);
        }
    }

    @Override
    protected void processEvent(LogMinerEventRow event) throws SQLException, InterruptedException {
        resolveTransactionId(event);
        super.processEvent(event);
    }

    @Override
    protected void handleStartEvent(LogMinerEventRow event) {
        final String transactionId = event.getTransactionId();
        if (isNoTransactionId(transactionId)) {
            LOGGER.debug("Skipping START event at SCN {} that has no transaction identifier.", event.getScn());
            return;
        }
        if (!isRecentlyProcessed(transactionId)) {
            if (getConfig().isDeferredLogMinerTransactionStartBehaviorEnabled() && !Strings.isNullOrEmpty(transactionId)) {
                final Transaction transaction = getTransactionCache().getTransaction(transactionId);
                if (transaction != null) {
                    // The transaction was promoted and its rows are being re-read
                    LOGGER.trace("Transaction {} is not yet committed and START event detected.", transactionId);
                    getTransactionCache().resetTransactionToStart(transaction);
                    return;
                }
                deferredTransactions.computeIfAbsent(transactionId, id -> {
                    LOGGER.trace("Deferring transaction {} start event.", id);
                    return new DeferredTransaction(id, event.getScn(), event.getChangeTime(),
                            event.getUserName(), event.getClientId(), event.getThread());
                });
                return;
            }

            final Transaction transaction = getTransactionCache().getTransaction(transactionId);
            if (transaction == null) {
                getTransactionCache().addTransaction(new Transaction(event));
                getMetrics().setActiveTransactionCount(getTransactionCache().getTransactionCount());
            }
            else {
                LOGGER.trace("Transaction {} is not yet committed and START event detected.", transactionId);
                getTransactionCache().resetTransactionToStart(transaction);
            }
        }
    }

    @Override
    protected void handleCommitEvent(LogMinerEventRow row) throws InterruptedException {
        final String transactionId = row.getTransactionId();
        if (isRecentlyProcessed(transactionId)) {
            LOGGER.debug("\tTransaction is already committed, skipped.");
            return;
        }

        final Transaction transaction = getTransactionCache().getAndRemoveTransaction(transactionId);
        boolean removedDeferredTransaction = false;
        if (transaction == null) {
            // Check if the transaction was deferred and never promoted
            if (!Strings.isNullOrEmpty(transactionId) && deferredTransactions.remove(transactionId) != null) {
                LOGGER.debug("Transaction {} was deferred with no DML events, removing on commit.", transactionId);
                removedDeferredTransaction = true;
            }

            if (!getOffsetContext().getCommitScn().hasEventScnBeenHandled(row)) {
                LOGGER.debug("Transaction {} not found in cache with SCN {}, no events to commit.", transactionId, row.getScn());
            }

            // In the event the transaction was prematurely removed due to retention policy, when we do find
            // the transaction's commit in the logs in the future, we should remove the entry if it exists
            // to avoid any potential memory-leak with the cache.
            getTransactionCache().removeAbandonedTransaction(row.getTransactionId());
        }

        final Scn smallestScn = calculateSmallestScn();
        final Scn commitScn = row.getScn();
        if (getOffsetContext().getCommitScn().hasEventScnBeenHandled(row)) {
            if (transaction != null) {
                if (transaction.getNumberOfEvents() > 0) {
                    final Scn lastCommittedScn = getOffsetContext().getCommitScn().getCommitScnForRedoThread(row.getThread());
                    LOGGER.debug("Transaction {} has already been processed. "
                            + "Offset Commit SCN {}, Transaction Commit SCN {}, Last Seen Commit SCN {}.",
                            transactionId, getOffsetContext().getCommitScn(), commitScn, lastCommittedScn);
                }
                cleanupAfterTransactionRemovedFromCache(transaction, false);
                getMetrics().setActiveTransactionCount(getTransactionCache().getTransactionCount());
                getMetrics().setBufferedEventCount(getTransactionCache().getTransactionEvents());
            }
            return;
        }

        int numEvents = (transaction == null) ? 0 : getTransactionEventCount(transaction);

        // There are situations where Oracle records empty transactions in the redo and these
        // do not make any changes. In such cases, LogMiner fails to reconcile the thread id
        // for the commit, and leaves it assigned to 0. This ultimately leads to the commit
        // recorded for the wrong redo thread. Given that we cannot just "guess" the thread
        // as there may not have been a transaction recorded at all when LOB isn't enabled,
        // all we can do is ignore the COMMIT.
        final boolean skipCommit = row.getThread() == 0 && numEvents == 0;

        LOGGER.debug("{} transaction {} with {} events (scn: {}, thread: {}, oldest buffer scn: {}): {}",
                skipCommit ? "Skipping commit for" : "Committing",
                transactionId, numEvents, row.getScn(), row.getThread(), smallestScn, row);

        if (skipCommit) {
            if (transaction != null) {
                cleanupAfterTransactionRemovedFromCache(transaction, false);
            }
            return;
        }

        Instant start = Instant.now();
        boolean dispatchTransactionCommittedEvent = false;
        if (numEvents > 0) {
            final boolean skipEvents = isTransactionSkippedAtCommit(transaction);
            dispatchTransactionCommittedEvent = !skipEvents;
            final ZoneOffset databaseOffset = getMetrics().getDatabaseOffset();
            StatementGroupCommitConsumer.Handler<LogMinerEvent> delegate = (event, eventTrxId, sequence) -> {
                // Update SCN in offset context only if processed SCN less than SCN of other transactions
                if (smallestScn.isNull() || commitScn.compareTo(smallestScn) < 0) {
                    getMetrics().setOldestScnDetails(event.getScn(), event.getChangeTime());
                }

                if (Objects.equals(getOffsetContext().getTransactionId(), transactionId)) {
                    if (getOffsetContext().getTransactionSequence() != null) {
                        if (getOffsetContext().getTransactionSequence() >= sequence) {
                            LOGGER.info("Skipping event {} in transaction {} - has already been sent.", sequence, transactionId);

                            Loggings.logDebugAndTraceRecord(
                                    LOGGER,
                                    event,
                                    "Skipping event {} in transaction {} - has already been sent.",
                                    sequence,
                                    transactionId);

                            return;
                        }
                    }
                }

                getOffsetContext().setEventScn(event.getScn());
                getOffsetContext().setEventCommitScn(row.getScn());
                getOffsetContext().setTransactionId(transactionId);
                getOffsetContext().setTransactionSequence(sequence);
                getOffsetContext().setUserName(transaction.getUserName());
                getOffsetContext().setSourceTime(event.getChangeTime().minusSeconds(databaseOffset.getTotalSeconds()));
                getOffsetContext().setTableId(event.getTableId());
                getOffsetContext().setRedoThread(row.getThread());
                getOffsetContext().setRsId(event.getRsId());
                getOffsetContext().setRowId(isStoredSchemaChange(event) ? "" : event.getRowIdAsString());
                getOffsetContext().setCommitTime(row.getChangeTime().minusSeconds(databaseOffset.getTotalSeconds()));

                if (sequence == 1) {
                    getOffsetContext().setStartScn(event.getScn());
                    getOffsetContext().setStartTime(event.getChangeTime().minusSeconds(databaseOffset.getTotalSeconds()));
                }

                if (event instanceof RedoSqlDmlEvent) {
                    getOffsetContext().setRedoSql(((RedoSqlDmlEvent) event).getRedoSql());
                }

                if (isStoredSchemaChange(event)) {
                    // The schema evolves even when the transaction's data changes are skipped
                    dispatchSchemaChangeEventAtCommit((LogMinerRedoEvent) event, transactionId, skipEvents);
                }
                else if (!skipEvents) {
                    dispatchDataChangeEventAtCommit((DmlEvent) event);
                }

                // Clear redo SQL
                getOffsetContext().setRedoSql(null);
            };

            try (StatementGroupCommitConsumer commitConsumer = new StatementGroupCommitConsumer(delegate,
                    SequenceSource.DISPATCH_ORDER, getConfig(), getSchema(),
                    (table, column, event) -> reselectLobValue(table, column, event, commitScn))) {
                getTransactionCache().forEachEventFiltered(transaction,
                        PartialRollbackFilter.forTransaction(getTransactionCache(), transaction, getConfig().isLobEnabled()), event -> {
                            if (!getContext().isRunning()) {
                                return false;
                            }
                            if (PartialRollbackFilter.isInternal(event.getEventType()) || event.isRollbackFlag()) {
                                // The filter only runs for a transaction with an undo, so these can reach here
                                return true;
                            }
                            if (isStoredSchemaChange(event)) {
                                // Events held for grouping are dispatched first, and the schema change has its own place in
                                // the transaction, so that a resumed transaction skips it like any other event, and the
                                // rows after it are parsed with the changed schema
                                LOGGER.trace("Dispatching event {}", event.getEventType());
                                commitConsumer.acceptBarrier(event, transactionId);
                            }
                            else {
                                resolveAtCommit((LogMinerRedoEvent) event, transactionId, resolved -> {
                                    LOGGER.trace("Dispatching event {}", resolved.getEventType());
                                    commitConsumer.accept(resolved, transactionId);
                                });
                            }
                            return true;
                        });
            }

            if (!getContext().isRunning()) {
                return;
            }
        }

        getOffsetContext().getCommitScn().recordCheckpoint(row);
        getOffsetContext().setEventScn(commitScn);
        getOffsetContext().setRsId(row.getRsId());
        getOffsetContext().setRowId("");
        getOffsetContext().setStartScn(Scn.NULL);
        getOffsetContext().setCommitTime(null);
        getOffsetContext().setStartTime(null);

        if (dispatchTransactionCommittedEvent) {
            getEventDispatcher().dispatchTransactionCommittedEvent(getPartition(), getOffsetContext(), transaction.getChangeTime());
        }

        getBatchMetrics().commitObserved();

        if (transaction != null) {
            finalizeTransaction(transactionId, commitScn, false);
            cleanupAfterTransactionRemovedFromCache(transaction, false);
            getMetrics().calculateLagFromSource(row.getChangeTime());
            getMetrics().setActiveTransactionCount(getTransactionCache().getTransactionCount());
            getMetrics().setBufferedEventCount(getTransactionCache().getTransactionEvents());
        }
        else if (removedDeferredTransaction) {
            getMetrics().setActiveTransactionCount(getTransactionCache().getTransactionCount());
            getMetrics().setBufferedEventCount(getTransactionCache().getTransactionEvents());
        }

        updateCommitMetrics(row, Duration.between(start, Instant.now()), numEvents);
    }

    @Override
    protected void handleRollbackEvent(LogMinerEventRow event) {
        final String transactionId = event.getTransactionId();
        if (getTransactionCache().containsTransaction(transactionId)) {
            LOGGER.debug("Transaction {} was rolled back.", transactionId);
            finalizeTransaction(transactionId, event.getScn(), true);
            getMetrics().setActiveTransactionCount(getTransactionCache().getTransactionCount());
            getMetrics().setBufferedEventCount(getTransactionCache().getTransactionEvents());
        }
        else if (removeDeferredTransaction(transactionId)) {
            LOGGER.debug("Transaction {} was in deferred state, removed on rollback.", transactionId);
        }
        else {
            LOGGER.debug("Transaction {} not found in cache, no events to rollback.", transactionId);

            // In the event the transaction was prematurely removed due to retention policy, when we do find
            // the transaction's rollback in the logs in the future, we should remove the entry if it exists
            // to avoid any potential memory-leak with the cache.
            getTransactionCache().removeAbandonedTransaction(transactionId);
        }

        // A rollback is a checkpoint of its redo thread, just like a commit, so that the offset can advance
        // to it when the rollback leaves no in-flight transactions behind. A rollback mined again after a
        // restart may be older than the recorded checkpoint, and recording it would move the checkpoint
        // backward. Like commits of empty transactions, LogMiner may fail to resolve the redo thread and
        // report 0, and recording it would create a checkpoint for a redo thread that does not exist.
        if (getOffsetContext().getCommitScn().hasEventScnBeenHandled(event)) {
            LOGGER.debug("Rollback of transaction {} with SCN {} has already been handled.", transactionId, event.getScn());
        }
        else if (event.getThread() == 0) {
            LOGGER.debug("Skipping checkpoint for rollback of transaction {} with SCN {} with no redo thread.", transactionId, event.getScn());
        }
        else {
            getOffsetContext().getCommitScn().recordCheckpoint(event);
        }

        getMetrics().incrementRolledBackTransactionCount();
        getMetrics().addRolledBackTransactionId(transactionId);
        getBatchMetrics().rollbackObserved();
    }

    private boolean removeDeferredTransaction(String transactionId) {
        return !Strings.isNullOrEmpty(transactionId) && deferredTransactions.remove(transactionId) != null;
    }

    /**
     * @param prefix the undo segment and slot of a transaction id
     * @param scn the SCN of the row that is being resolved
     * @return the transactions in flight with that undo segment and slot that had started by the row's SCN
     */
    private List<MatchedTransaction> getMatchingTransactionsByPrefix(String prefix, Scn scn) {
        final List<MatchedTransaction> matches = new ArrayList<>();
        matches.addAll(getTransactionCache().streamTransactionsAndReturn(
                stream -> stream.filter(t -> t.getTransactionId().startsWith(prefix) && !isWithoutSequence(t.getTransactionId()))
                        .filter(t -> t.getStartScn().compareTo(scn) <= 0)
                        .map(t -> new MatchedTransaction(t.getTransactionId(), t.getStartScn(), t.getChangeTime(), false))
                        .toList()));
        matches.addAll(deferredTransactions.values().stream()
                .filter(t -> t.transactionId().startsWith(prefix) && !isWithoutSequence(t.transactionId()))
                .filter(t -> t.startScn().compareTo(scn) <= 0)
                .map(t -> new MatchedTransaction(t.transactionId(), t.startScn(), t.changeTime(), true))
                .toList());
        return matches;
    }

    private Scn getOldestDeferredTransactionStartScn() {
        return deferredTransactions.values().stream()
                .map(DeferredTransaction::startScn)
                .min(Scn::compareTo)
                .orElse(Scn.NULL);
    }

    @Override
    protected void handleSchemaChangeEvent(LogMinerEventRow event) throws InterruptedException {
        if (isSchemaChangeEventSkipped(event)) {
            return;
        }

        if (!Strings.isNullOrEmpty(event.getTableName())) {
            // Applied when the transaction commits, so that the schema only changes if the transaction does, in
            // its place among the transaction's events
            Loggings.logDebugAndTraceRecord(LOGGER, event, "Buffering DDL event with SCN {}: {}",
                    event.getScn(), Loggings.maybeRedactSensitiveData(event.getRedoSql()));
            enqueueEvent(event, new LogMinerRedoEvent(event));
        }
    }

    @Override
    protected void handleTruncateEvent(LogMinerEventRow event) {
        // A TRUNCATE is emitted when its transaction commits, see dispatchTruncateEventAtCommit
        throw new IllegalStateException("The buffered adapter emits TRUNCATE when its transaction commits");
    }

    @Override
    protected void handleReplicationMarkerEvent(LogMinerEventRow event) {
        // GoldenGate creates replication markers in the redo logs periodically and these entries can lead to
        // the construction of a transaction in the buffer that never has a COMMIT or ROLLBACK. When this is
        // done by Oracle, we should automatically discard the transaction from the buffer to avoid the low
        // watermark from advancing safely.
        final String transactionId = event.getTransactionId();
        final Transaction transaction = getTransactionCache().getTransaction(transactionId);
        if (transaction != null) {
            LOGGER.debug("Skipping GoldenGate replication marker for transaction {} with SCN {}", transactionId, event.getScn());
            getTransactionCache().removeTransactionEvents(transaction);
            getTransactionCache().removeTransaction(transaction);
        }
        // It should not exist in this cache, but in case.
        getTransactionCache().removeAbandonedTransaction(transactionId);
    }

    @Override
    protected boolean isNoDataProcessedInBatchAndAtEndOfArchiveLogs() {
        return !getMetrics().getBatchMetrics().hasJdbcRows();
    }

    @Override
    protected List<String> getActiveTransactionIds() {
        return getTransactionCache().streamTransactionsAndReturn(stream -> stream.map(Transaction::getTransactionId).toList());
    }

    /**
     * Gives a row whose transaction id has no sequence ({@code ffffffff}) the id of the transaction in flight
     * that it belongs to, so that every later step finds the transaction by its real id.
     * <p>
     * Oracle reuses an undo slot only after its transaction has ended, so the row belongs to the transaction
     * with its undo segment and slot that started last, at or before the row's SCN. Any older match is a
     * transaction whose end was missed: it is reported once per mining pass, and removed if it is deferred.
     *
     * @param event the row, should not be {@code null}
     */
    private void resolveTransactionId(LogMinerEventRow event) {
        final String transactionId = event.getTransactionId();
        if (!isWithoutSequence(transactionId)) {
            return;
        }

        final List<MatchedTransaction> matches = getMatchingTransactionsByPrefix(
                transactionId.substring(0, ORACLE_TRANSACTION_ID_PREFIX_LENGTH), event.getScn());
        if (matches.isEmpty()) {
            LOGGER.debug("No transaction in flight that had started by SCN {} has the undo segment and slot of transaction {}.",
                    event.getScn(), transactionId);
            return;
        }

        final MatchedTransaction resolved = matches.stream().max(Comparator.comparing(MatchedTransaction::startScn)).orElseThrow();
        if (matches.size() > 1) {
            boolean reported = true;
            for (MatchedTransaction candidate : matches) {
                if (candidate != resolved && miningPass.reportSuperseded(candidate.transactionId())) {
                    reported = false;
                }
            }
            if (!reported) {
                getMetrics().incrementAmbiguousTransactionIdCount();
                LOGGER.warn("Transaction {} has no sequence and {} transactions in flight have its undo segment and slot: {}. " +
                        "Oracle reuses an undo slot only after its transaction has ended, so the end of all but the most recent " +
                        "one was missed. The row is assigned to transaction {} (startScn={}).",
                        transactionId, matches.size(), matches.stream().map(MatchedTransaction::transactionId).collect(Collectors.joining(", ")),
                        resolved.transactionId(), resolved.startScn());
            }
            for (MatchedTransaction candidate : matches) {
                if (candidate != resolved && candidate.deferred() && removeDeferredTransaction(candidate.transactionId())) {
                    LOGGER.warn("Removed the deferred transaction {} (startScn={}, changeTime={}) whose undo slot was reused.",
                            candidate.transactionId(), candidate.startScn(), candidate.changeTime());
                }
            }
        }

        LOGGER.debug("Resolved transaction {} to the transaction in flight {}.", transactionId, resolved.transactionId());
        event.setTransactionId(resolved.transactionId());
    }

    private static boolean isWithoutSequence(String transactionId) {
        return !Strings.isNullOrEmpty(transactionId) && transactionId.endsWith(NO_SEQUENCE_TRX_ID_SUFFIX);
    }

    /**
     * Calculates the new SCN that will be used as the resume position for the next iteration.
     *
     * @param startScn the current iteration's lower bounds system change number
     * @param endScn the current iteration's upper bounds system change number
     * @param maxCheckpointScn the current maximum scn of the last commit or rollback across redo threads
     * @return the new resume position change number for the next iteration
     * @throws InterruptedException if the thread is interrupted
     */
    private ProcessResult calculateNewStartScn(Scn startScn, Scn endScn, Scn maxCheckpointScn) throws InterruptedException {

        if (!getBatchMetrics().hasJdbcRows()) {
            // When no rows are processed, don't advance the SCN
            // Nothing was read, so processedUpToScn keeps the previous iteration's value. The start
            // SCN is not used, as with LOB support it is the mining session start, which can be
            // before commits that streaming has already emitted.
            return new ProcessResult(getLogMinerContext().getCurrentSessionStartScn(), startScn);
        }

        abandonTransactions(getConfig().getLogMiningTransactionRetention());

        if (getConfig().isDeferredLogMinerTransactionStartBehaviorEnabled()) {
            cleanupDeferredTransactions(getConfig().getLogMiningDeferredTransactionRetention());
        }

        // Cleanup caches based on current state of the transaction cache
        final Scn minCacheScn;
        final Instant minCacheScnChangeTime;
        final Optional<LogMinerTransactionCache.ScnDetails> eldestScnDetails = getTransactionCache().getEldestTransactionScnDetailsInCache();
        if (eldestScnDetails.isPresent()) {
            minCacheScn = eldestScnDetails.get().scn();
            minCacheScnChangeTime = eldestScnDetails.get().changeTime();
        }
        else {
            minCacheScn = Scn.NULL;
            minCacheScnChangeTime = null;
        }

        if (!lastProcessedScn.isNull() && lastProcessedScn.compareTo(endScn) < 0) {
            // The last processed SCN is before the end SCN for this mining step, so the next read position
            // should start at this SCN position.
            endScn = lastProcessedScn;
        }

        // The query read every event with an SCN in (startScn, endScn]
        processedUpToScn = endScn;

        getMetrics().setOldestScnDetails(minCacheScn, minCacheScnChangeTime);

        if (getConfig().isDeferredLogMinerTransactionStartBehaviorEnabled()) {
            // When using deferred transaction start behavior, the mining window slides block-by-block,
            // unless in-flight transactions are re-read below.
            final Scn miningSessionStartScn = endScn.subtract(Scn.ONE);

            // The offset SCN must not advance past the oldest in-flight transaction's start SCN,
            // considering both the deferred metadata map and the promoted (DML-bearing) transaction
            // cache. This ensures that on restart the connector goes back far enough to re-mine
            // the START events of deferred transactions and to reconstruct any non-persisted
            // transactions that were already promoted into the cache.
            final Scn oldestDeferredScn = getOldestDeferredTransactionStartScn();
            final Scn oldestScn;
            if (oldestDeferredScn.isNull()) {
                oldestScn = minCacheScn;
            }
            else if (minCacheScn.isNull()) {
                oldestScn = oldestDeferredScn;
            }
            else {
                oldestScn = oldestDeferredScn.compareTo(minCacheScn) <= 0 ? oldestDeferredScn : minCacheScn;
            }

            final Scn offsetScn;
            if (!oldestScn.isNull() && !maxCheckpointScn.isNull() && oldestScn.compareTo(maxCheckpointScn) < 0) {
                offsetScn = oldestScn.subtract(Scn.ONE);
            }
            else if (!maxCheckpointScn.isNull()) {
                offsetScn = maxCheckpointScn;
            }
            else {
                offsetScn = Scn.NULL;
            }

            if (!offsetScn.isNull()) {
                getOffsetContext().setScn(offsetScn);
            }

            getMetrics().setOffsetScn(getOffsetContext().getScn());

            if (getConfig().isLogMiningBufferRereadTransactions() && !oldestScn.isNull()) {
                // Re-read in-flight transactions so a late row with a lower SCN is not skipped. Deferred transactions
                // without DML pin it too, as the late row may be their first one.
                final Scn rereadStartScn = oldestScn.subtract(Scn.ONE);
                resetTransactionsForReread(rereadStartScn);
                return new ProcessResult(rereadStartScn, rereadStartScn);
            }

            return new ProcessResult(miningSessionStartScn, endScn);
        }

        if (!minCacheScn.isNull()) {
            // Cache have values
            // By default, the mining window starts at the oldest transaction in the cache.
            // If window max is configured, it may be adjusted to not pin on long-running transactions.
            final Scn miningSessionStartScn = applyWindowMaxAdjustment(
                    minCacheScn.subtract(Scn.ONE),
                    endScn,
                    minCacheScn,
                    minCacheScnChangeTime);

            getOffsetContext().setScn(miningSessionStartScn);

            getMetrics().setOffsetScn(getOffsetContext().getScn());

            // Out-of-line LOB/XML rows can arrive after rows with higher SCNs, so re-read buffered transactions.
            // Only possible if the window still covers the eldest transaction's start.
            final boolean rereadTransactions = getConfig().isLobEnabled()
                    || (getConfig().isLogMiningBufferRereadTransactions() && miningSessionStartScn.compareTo(minCacheScn) < 0);
            if (rereadTransactions) {
                resetTransactionsForReread(miningSessionStartScn);
            }
            return new ProcessResult(miningSessionStartScn, rereadTransactions ? miningSessionStartScn : endScn);
        }
        else {
            // Cache has no values
            final Scn miningSessionStartScn = endScn.subtract(Scn.ONE);

            if (!maxCheckpointScn.isNull()) {
                // If transactions have been committed or rolled back, advance to the max checkpoint value
                getOffsetContext().setScn(maxCheckpointScn);
            }

            getMetrics().setOffsetScn(getOffsetContext().getScn());
            return new ProcessResult(miningSessionStartScn, endScn);
        }
    }

    /**
     * Resets the buffered transactions that a re-read after the given SCN replays from their first event, so their
     * events are matched by position, including transactions whose START was never mined. Transactions that started
     * at or before the SCN are only partially re-read, so they keep their events.
     */
    private void resetTransactionsForReread(Scn readStartScn) {
        final LogMinerTransactionCache cache = getTransactionCache();
        cache.streamTransactionsAndReturn(stream -> stream.filter(t -> t.getStartScn().compareTo(readStartScn) > 0).toList())
                .forEach(cache::resetTransactionToStart);
    }

    /**
     * Adjusts the mining session start SCN based on the window max duration threshold.
     * <p>
     * When {@code log.mining.window.max.ms} is configured, this method prevents long-running
     * transactions from pinning the mining window to an old position. If the oldest
     * transaction in the cache exceeds the window threshold, this method finds the oldest
     * transaction that falls within the acceptable window, or advances to the end SCN if all
     * transactions are too old.
     * <p>
     * Long-running transactions will still be captured when they eventually commit, but they
     * won't force the connector to re-mine an ever-growing window of redo logs.
     *
     * @param defaultStartScn the default start SCN (oldest transaction minus one)
     * @param endScn the current end SCN of the mining window
     * @param minCacheScn the SCN of the oldest transaction in the cache
     * @param minCacheScnChangeTime the change time of the oldest transaction in the cache
     * @return the adjusted start SCN, or {@code defaultStartScn} if no adjustment is needed
     */
    private Scn applyWindowMaxAdjustment(Scn defaultStartScn, Scn endScn,
                                         Scn minCacheScn, Instant minCacheScnChangeTime) {
        final Duration windowMaxMs = getConfig().getLogMiningWindowMaxMs();
        if (windowMaxMs.toMillis() <= 0 || lastProcessedScnChangeTime == null) {
            return defaultStartScn;
        }

        // Mark in offsets that the window advance feature has been enabled
        if (!getOffsetContext().isWindowAdvanceEnabled()) {
            getOffsetContext().setWindowAdvanceEnabled();
        }

        final Instant thresholdTime = lastProcessedScnChangeTime.minus(windowMaxMs);

        // Check if the oldest transaction exceeds the window threshold
        if (minCacheScnChangeTime == null || minCacheScnChangeTime.compareTo(thresholdTime) >= 0) {
            // Oldest transaction is within the window, no adjustment needed
            return defaultStartScn;
        }

        // The oldest transaction exceeds the threshold, find a suitable start SCN
        // by looking for the oldest transaction that falls within the window
        final Optional<LogMinerTransactionCache.ScnDetails> activeScnDetails = getTransactionCache()
                .streamTransactionsAndReturn(stream -> stream
                        .filter(t -> t.getChangeTime().compareTo(thresholdTime) >= 0)
                        .map(t -> new LogMinerTransactionCache.ScnDetails(t.getStartScn(), t.getChangeTime()))
                        .min(Comparator.comparing(LogMinerTransactionCache.ScnDetails::scn)));

        Scn adjustedStartScn;
        if (activeScnDetails.isPresent()) {
            // Found a transaction within the window, use its start SCN
            adjustedStartScn = activeScnDetails.get().scn().subtract(Scn.ONE);
        }
        else {
            // All transactions are older than the window max duration
            // Advance to the end SCN (like we do when the cache is empty)
            adjustedStartScn = endScn.subtract(Scn.ONE);
        }

        // Safety check: never advance past the end SCN
        final Scn maxAllowedScn = endScn.subtract(Scn.ONE);
        if (adjustedStartScn.compareTo(maxAllowedScn) > 0) {
            adjustedStartScn = maxAllowedScn;
        }

        // Log a warning, but only once per oldest transaction SCN to avoid flooding logs
        if (!minCacheScn.equals(lastLoggedWindowAdvanceScn)) {
            WINDOW_ADVANCED.warn("Mining window lower bound advanced past transaction at SCN {} to SCN {} " +
                    "due to log.mining.window.max.ms threshold ({}ms). " +
                    "Long-running transactions older than the threshold will continue to be captured " +
                    "but won't pin the mining window.",
                    minCacheScn, adjustedStartScn, windowMaxMs.toMillis());
            lastLoggedWindowAdvanceScn = minCacheScn;
        }

        return adjustedStartScn;
    }

    /**
     * Calculates the smallest system change number currently in the transaction cache, if any exist.
     *
     * @return the smallest cached scn or {@link Scn#NULL} if the cache is empty
     */
    private Scn calculateSmallestScn() {
        return getTransactionCache().getEldestTransactionScnDetailsInCache()
                .map(scnDetails -> {
                    getMetrics().setOldestScnDetails(scnDetails.scn(), scnDetails.changeTime());
                    return scnDetails.scn();
                })
                .orElseGet(() -> {
                    getMetrics().setOldestScnDetails(Scn.valueOf(-1), null);
                    return Scn.NULL;
                });
    }

    /**
     * Perform necessary cache cleanup actions after the given transaction was removed.
     *
     * @param transaction the transaction that was removed, should not be {@code null}
     * @param isAbandoned true if the transaction was removed because it was abandoned, false otherwise
     */
    private void cleanupAfterTransactionRemovedFromCache(Transaction transaction, boolean isAbandoned) {
        if (isAbandoned) {
            getTransactionCache().abandon(transaction);
        }
        else {
            getTransactionCache().removeAbandonedTransaction(transaction.getTransactionId());
        }
        getTransactionCache().removeTransactionEvents(transaction);
    }

    @Override
    protected boolean hasEventBeenProcessed(LogMinerEventRow event) {
        final String transactionId = event.getTransactionId();
        if (isRecentlyProcessed(transactionId)) {
            LOGGER.debug("Transaction {} has been seen by connector, skipped.", transactionId);
            return true;
        }
        else if (getTransactionCache().isAbandoned(transactionId)) {
            LOGGER.debug("Event for abandoned transaction {}, skipped.", transactionId);
            return true;
        }

        return isEventIncludedInSnapshot(event);
    }

    /**
     * Emits the change event of a data change that the commit consumer dispatched.
     *
     * @param dmlEvent the event, should not be {@code null}
     * @throws InterruptedException if the thread is interrupted
     */
    private void dispatchDataChangeEventAtCommit(DmlEvent dmlEvent) throws InterruptedException {
        final LogMinerChangeRecordEmitter logMinerChangeRecordEmitter;
        if (dmlEvent instanceof TruncateEvent) {
            // a truncate event is seen by logminer as a DDL event type.
            // So force this here to be a Truncate Operation.
            logMinerChangeRecordEmitter = new LogMinerChangeRecordEmitter(
                    getConfig(),
                    getPartition(),
                    getOffsetContext(),
                    Envelope.Operation.TRUNCATE,
                    dmlEvent.getOldValues(),
                    dmlEvent.getNewValues(),
                    getSchema().tableFor(dmlEvent.getTableId()),
                    getSchema(),
                    Clock.system());
        }
        else {
            logMinerChangeRecordEmitter = new LogMinerChangeRecordEmitter(
                    getConfig(),
                    getPartition(),
                    getOffsetContext(),
                    dmlEvent.getEventType(),
                    dmlEvent.getOldValues(),
                    dmlEvent.getNewValues(),
                    getSchema().tableFor(dmlEvent.getTableId()),
                    getSchema(),
                    Clock.system());
        }
        getEventDispatcher().dispatchDataChangeEvent(getPartition(), dmlEvent.getTableId(), logMinerChangeRecordEmitter);
    }

    /**
     * Applies a schema change of the committing transaction. A {@code TRUNCATE} emits its change event through
     * the emitter's callback, with the same offsets.
     *
     * @param event the schema change, should not be {@code null}
     * @param transactionId the transaction the schema change belongs to
     * @param skipEvents whether the transaction's data changes are skipped
     * @throws InterruptedException if the thread is interrupted
     */
    private void dispatchSchemaChangeEventAtCommit(LogMinerRedoEvent event, String transactionId, boolean skipEvents) throws InterruptedException {
        LOGGER.debug("Processing DDL event with SCN {}: {}", event.getScn(), Loggings.maybeRedactSensitiveData(event.getRedoSql()));
        dispatchSchemaChangeEvent(event.getTableId(), event.getObjectId(), event.getRedoSql(), event.getChangeTime(),
                () -> dispatchTruncateEventAtCommit(event, transactionId, skipEvents));
    }

    private void dispatchTruncateEventAtCommit(LogMinerRedoEvent event, String transactionId, boolean skipEvents) throws InterruptedException {
        if (skipEvents) {
            return;
        }
        try {
            final Table table = getTableForDataEvent(event.getTableId());
            if (table != null) {
                LOGGER.debug("Dispatching TRUNCATE event for table '{}' with SCN {}", table.id(), event.getScn());
                final LogMinerEventRow row = LogMinerEventRow.fromRedoEvent(event, transactionId);
                dispatchDataChangeEventAtCommit(new TruncateEvent(row, parseTruncateEvent(row)));
            }
        }
        catch (SQLException e) {
            LOGGER.warn("Failed to process truncate event", e);
            getMetrics().incrementWarningCount();
        }
    }

    /**
     * Checks whether the given transaction should be skipped at commit time by inspecting various
     * criteria that may not have been applied at query time during to the configured query filter
     * mode.
     *
     * @param transaction the transaction, should not be {@code null}
     * @return true if the transaction should be skipped and not dispatched, false otherwise
     */
    private boolean isTransactionSkippedAtCommit(Transaction transaction) {
        // todo: can this be moved to earlier in the processing loop to avoid buffering?
        return transaction != null && (isUserNameSkipped(transaction.getUserName()) || isClientIdSkipped(transaction.getClientId()));
    }

    /**
     * Performs finalization steps for a transaction when its committed or rolled back.
     *
     * @param transactionId the transaction identifier, should not be {@code null}
     * @param eventScn the event's system change number, should not be {@code null}
     * @param rollbackEvent true if the transaction was rolled back, false if it was committed
     */
    private void finalizeTransaction(String transactionId, Scn eventScn, boolean rollbackEvent) {
        if (rollbackEvent) {
            final Transaction transaction = getTransactionCache().getTransaction(transactionId);
            if (transaction != null) {
                getTransactionCache().removeTransactionEvents(transaction);
                getTransactionCache().removeTransaction(transaction);
            }
        }

        getTransactionCache().removeAbandonedTransaction(transactionId);

        // An id without a sequence names only an undo segment and slot, which a later transaction reuses, so
        // remembering it would skip that transaction's rows; a re-read relies on the commit SCN instead
        if (!isWithoutSequence(transactionId)) {
            getTransactionCache().markTransactionProcessed(transactionId, eventScn);
        }
    }

    @Override
    protected void enqueueEvent(LogMinerEventRow event, LogMinerEvent dispatchedEvent) throws InterruptedException {
        final String transactionId = event.getTransactionId();
        if (isNoTransactionId(transactionId)) {
            LOGGER.warn("Skipping {} event for table {} at SCN {} that has no transaction identifier, the change is not captured.",
                    event.getEventType(), event.getTableId(), event.getScn());
            return;
        }

        Transaction transaction = getTransactionCache().getTransaction(transactionId);
        if (transaction == null) {
            // Check if this transaction is in the deferred state and promote it
            if (!Strings.isNullOrEmpty(transactionId)) {
                final DeferredTransaction deferred = deferredTransactions.remove(transactionId);
                if (deferred != null) {
                    LOGGER.trace("Promoting deferred transaction {} to the transaction cache.", transactionId);
                    transaction = createTransaction(deferred);
                    getTransactionCache().addTransaction(transaction);
                    getMetrics().setActiveTransactionCount(getTransactionCache().getTransactionCount());
                }
                else if (event.isRollbackFlag() && isWithoutSequence(transactionId)) {
                    // No transaction in flight has the undo's segment and slot, see resolveTransactionId, so the
                    // change it undoes was never buffered and there is nothing to undo
                    LOGGER.debug("Undo change of transaction {} matches no transaction in flight, skipped.", transactionId);
                    return;
                }
            }

            if (transaction == null) {
                LOGGER.trace("Transaction {} is not in cache, creating.", transactionId);
                transaction = new Transaction(event);
                getTransactionCache().addTransaction(transaction);

                getMetrics().setActiveTransactionCount(getTransactionCache().getTransactionCount());
            }
        }

        final int eventId = transaction.getNextEventId();
        if (!getTransactionCache().containsTransactionEvent(transaction, eventId)) {
            // Add new event at eventId offset
            LOGGER.trace("Transaction {}, adding event reference at key {}", transactionId, transaction.getEventId(eventId));
            getTransactionCache().addTransactionEvent(transaction, eventId, dispatchedEvent);
            getMetrics().calculateLagFromSource(event.getChangeTime());

            getMetrics().setBufferedEventCount(getTransactionCache().getTransactionEvents());
        }

        // An INTERNAL row with the undo flag is bookkeeping, not an undo of a stored change
        if (event.isRollbackFlag() && event.getEventType() != EventType.INTERNAL) {
            getMetrics().increasePartialRollbackCount();
            getBatchMetrics().partialRollbackObserved();

            Loggings.logDebugAndTraceRecord(LOGGER, event,
                    "Undo change on table '{}' applied to transaction event with row-id '{}'",
                    event.getTableId(), event.getRowId());
        }

        // When using Infinispan, this extra put is required so that the state is properly synchronized
        getTransactionCache().syncTransaction(transaction);
    }

    /**
     * Check whether the transaction's cached event count exceeds the configured event threshold limit.
     *
     * @param transaction the transaction, should not be {@code null}
     * @return true if the transaction's event count exceeds the threshold limit, false otherwise
     */
    private boolean isTransactionOverEventThreshold(Transaction transaction) {
        if (getConfig().getLogMiningBufferTransactionEventsThreshold() <= 0) {
            return false;
        }
        return getTransactionEventCount(transaction) >= getConfig().getLogMiningBufferTransactionEventsThreshold();
    }

    /**
     * Abandons the given transaction with an event count that exceeds the configured threshold limit.
     *
     * @param transaction the transaction, should not be {@code null}
     */
    private void abandonTransactionOverEventThreshold(Transaction transaction) {
        LOGGER.warn("Transaction {} exceeds maximum allowed number of events, transaction will be abandoned.", transaction.getTransactionId());
        getMetrics().incrementWarningCount();
        getTransactionCache().getAndRemoveTransaction(transaction.getTransactionId());
        cleanupAfterTransactionRemovedFromCache(transaction, true);
        getMetrics().incrementOversizedTransactionCount();
    }

    /**
     * Abandons all transactions that have been cached longer than the retention period based on the last
     * processed event's system change number. Passing {@link Duration#ZERO} skips the abandon step.
     * <p>
     * The offset is not changed here; the next mining pass derives it from the remaining transactions
     * in the cache or from the last commit or rollback.
     *
     * @param retention the retention duration, should not be {@code null}
     * @throws InterruptedException if the thread is interrupted
     */
    @VisibleForTesting
    protected void abandonTransactions(Duration retention) throws InterruptedException {
        if (!Duration.ZERO.equals(retention)) {
            final Scn smallestScn = getTransactionCache().getEldestTransactionScnDetailsInCache()
                    .map(LogMinerTransactionCache.ScnDetails::scn)
                    .orElse(Scn.NULL);

            // Only perform transaction abandonment if the cache has any entries
            // If the cache is empty, this can be skipped.
            if (smallestScn.isNull()) {
                return;
            }

            Optional<Scn> lastScnToAbandonTransactions = getLastScnToAbandon(getStreamingConnection(), retention);
            if (lastScnToAbandonTransactions.isPresent()) {
                Scn thresholdScn = lastScnToAbandonTransactions.get();
                if (thresholdScn.compareTo(smallestScn) >= 0) {
                    Map<String, Transaction> abandoned = getTransactionCache().streamTransactionsAndReturn(stream -> stream
                            .filter(t -> t.getStartScn().compareTo(thresholdScn) <= 0)
                            .collect(Collectors.toMap(Transaction::getTransactionId, t -> t)));

                    boolean first = true;
                    for (Map.Entry<String, Transaction> entry : abandoned.entrySet()) {
                        if (first) {
                            LOGGER.warn("All transactions with SCN <= {} will be abandoned.", thresholdScn);
                            first = false;
                        }
                        String key = entry.getKey();
                        Transaction value = entry.getValue();

                        LOGGER.warn("Transaction {} (start SCN {}, change time {}, redo thread {}, {} events{}) is being abandoned.",
                                key, value.getStartScn(), value.getChangeTime(), value.getRedoThreadId(),
                                value.getNumberOfEvents(), getLoggedAbandonedTransactionTableNames(value));

                        cleanupAfterTransactionRemovedFromCache(value, true);

                        getTransactionCache().removeTransaction(value);
                        getMetrics().addAbandonedTransactionId(key);
                    }

                    if (!abandoned.isEmpty()) {
                        getMetrics().setActiveTransactionCount(getTransactionCache().getTransactionCount());
                        getMetrics().setBufferedEventCount(getTransactionCache().getTransactionEvents());
                    }

                    if (LOGGER.isDebugEnabled()) {
                        LOGGER.debug("List of transactions in the cache before transactions being abandoned: [{}]",
                                String.join(",", abandoned.keySet()));

                        getTransactionCache().transactions(stream -> {
                            LOGGER.debug("List of transactions in the cache after transactions begin abandoned: [{}]",
                                    stream.map(Transaction::getTransactionId).collect(Collectors.joining(",")));
                        });
                    }

                    // Update the oldest scn metric are transaction abandonment
                    getTransactionCache().getEldestTransactionScnDetailsInCache().ifPresentOrElse(
                            scnDetails -> getMetrics().setOldestScnDetails(scnDetails.scn(), scnDetails.changeTime()),
                            () -> getMetrics().setOldestScnDetails(Scn.NULL, null));
                }
            }
        }
    }

    /**
     * Cleans up deferred transaction metadata that has been retained longer than the configured retention period.
     * <p>
     * This removes lightweight metadata for transactions that never emitted a DML event,
     * preventing memory leaks in the deferred transaction map. When the database cannot convert the
     * retention into a system change number, the change time of each deferred transaction is compared
     * with the change time of the last processed event instead.
     *
     * @param retention the retention duration, should not be {@code null}
     */
    private void cleanupDeferredTransactions(Duration retention) {
        if (Duration.ZERO.equals(retention) || deferredTransactions.isEmpty() || lastProcessedScn.isNull()) {
            return;
        }

        try {
            final Scn thresholdScn = getScnByTimeDelta(getStreamingConnection(), retention);
            removeDeferredTransactions(deferred -> deferred.startScn().compareTo(thresholdScn) <= 0,
                    "start SCN <= " + thresholdScn);
        }
        catch (SQLException e) {
            // This can happen when the last processed SCN has aged out of the UNDO_RETENTION.
            // Deferred transactions carry their own change time, so they can be expired by comparing
            // it with the change time of the last processed event, regardless of the transaction cache.
            if (lastProcessedScnChangeTime == null) {
                LOGGER.error("Cannot fetch SCN {} by given duration to calculate SCN to clean up deferred transactions", lastProcessedScn, e);
                getMetrics().incrementErrorCount();
                return;
            }

            final Instant thresholdTime = lastProcessedScnChangeTime.minus(retention);
            LOGGER.debug("Cannot fetch SCN {} by given duration, cleaning up deferred transactions based on change time {}.",
                    lastProcessedScn, thresholdTime, e);
            removeDeferredTransactions(deferred -> deferred.changeTime() != null && deferred.changeTime().isBefore(thresholdTime),
                    "change time before " + thresholdTime);
        }
    }

    private void removeDeferredTransactions(Predicate<DeferredTransaction> expired, String reason) {
        final List<String> removed = new ArrayList<>();
        deferredTransactions.values().removeIf(deferred -> {
            if (expired.test(deferred)) {
                removed.add(deferred.transactionId());
                return true;
            }
            return false;
        });
        if (!removed.isEmpty()) {
            LOGGER.debug("Cleaned up {} deferred transactions with {}: [{}]", removed.size(), reason, String.join(",", removed));
        }
    }

    /**
     * Computes the system change number that is the given {@code retention} before the last processed SCN.
     *
     * @param connection the database connection, should not be {@code null}
     * @param retention the retention period, should not be {@code null}
     * @return the computed system change number, never {@code null}
     * @throws SQLException if the database failed to compute the system change number
     */
    private Scn getScnByTimeDelta(OracleConnection connection, Duration retention) throws SQLException {
        final BigInteger scn = connection.singleOptionalValue(
                SqlUtils.getScnByTimeDeltaQuery(lastProcessedScn, retention),
                rs -> rs.getBigDecimal(1).toBigInteger());
        return new Scn(scn);
    }

    /**
     * Computes the log entry for the specified transaction that includes all affected tables with changes that
     * will be discarded by the connector.
     *
     * @param transaction the transaction being abandoned, should not be {@code null}
     * @return the log entry text, may be empty but never {@code null}
     * @throws InterruptedException if the thread is interrupted
     */
    private String getLoggedAbandonedTransactionTableNames(Transaction transaction) throws InterruptedException {
        if (ABANDONED_DETAILS_LOGGER.isDebugEnabled()) {
            final Set<String> tableNames = new HashSet<>();
            getTransactionCache().forEachEvent(transaction, event -> {
                // Undo markers and INTERNAL events carry no change of their own, mirror the commit path and skip them
                if (!PartialRollbackFilter.isInternal(event.getEventType()) && !event.isRollbackFlag()) {
                    tableNames.add(event.getTableId().identifier());
                }
                return true;
            });
            return String.format(", %d tables [%s]", tableNames.size(), String.join(",", tableNames));
        }
        return "";
    }

    /**
     * Computes the system change number boundary for abandoning transactions.
     * <p>
     * This method takes the {@link #lastProcessedScn} and the provided {@code retention} and subtracts
     * the retention from the last processed system change number. This will provide the position where
     * all transactions prior to that boundary are abandoned.
     *
     * @param connection the database connection, should not be {@code null}
     * @param retention the retention period, should not be {@code null}
     * @return an optional system change number if one was computed, or empty if the computation failed
     */
    private Optional<Scn> getLastScnToAbandon(OracleConnection connection, Duration retention) {
        try {
            if (lastProcessedScn.isNull()) {
                return Optional.empty();
            }
            return Optional.of(getScnByTimeDelta(connection, retention));
        }
        catch (SQLException e) {
            // This can happen when the last processed SCN has aged out of the UNDO_RETENTION.
            // In this case, we use a fallback in order to calculate the SCN based on the
            // change times in the transaction cache.
            if (lastProcessedScnChangeTime != null) {
                final Scn calculatedLastScn = getLastScnToAbandonFallbackByTransactionChangeTime(retention);
                if (!calculatedLastScn.isNull()) {
                    return Optional.of(calculatedLastScn);
                }
            }

            // Both SCN database calculation and fallback failed, log error.
            LOGGER.error("Cannot fetch SCN {} by given duration to calculate SCN to abandon", lastProcessedScn, e);
            getMetrics().incrementErrorCount();
            return Optional.empty();
        }
    }

    /**
     * A fallback approach to calculating the system change number boundary for abandoning transactions.
     * <p>
     * This approach walks the transaction cache and computes the age of each transaction since the last processed
     * event the connector saw. If the age exceeds the retention policy, we determine what is the maximum
     * starting position for all transactions.
     *
     * @param retention the retention, should not be {@code null}
     * @return the system change number boundary for abandoning transactions or {@link Scn#NULL} if cache is empty
     */
    private Scn getLastScnToAbandonFallbackByTransactionChangeTime(Duration retention) {
        LOGGER.debug("Getting abandon SCN breakpoint based on change time {} (retention {} minutes).",
                lastProcessedScnChangeTime, retention.toMinutes());

        return getTransactionCache().streamTransactionsAndReturn(stream -> stream.filter(t -> {
            final Instant changeTime = t.getChangeTime();
            final long diffMinutes = Duration.between(lastProcessedScnChangeTime, changeTime).abs().toMinutes();

            // We either now will capture the transaction's SCN because it is the first detected transaction
            // outside the configured retention period or the transaction has a start SCN that is more recent
            // than the current calculated SCN but is still outside the configured retention period.
            LOGGER.debug("Transaction {} with SCN {} started at {}, age is {} minutes.",
                    t.getTransactionId(), t.getStartScn(), changeTime, diffMinutes);
            return diffMinutes > 0 && diffMinutes > retention.toMinutes();
        })
                .max(Comparator.comparing(Transaction::getStartScn))
                .map(Transaction::getStartScn)
                .orElse(Scn.NULL));
    }

    /**
     * Logs all active and deferred transactions with their metadata, oldest first, at debug level.
     * Deferred transactions are reported on a separate line and only when the deferred map is non-empty.
     */
    private void logPendingTransactions() {
        if (LOGGER.isDebugEnabled() && !(getTransactionCache().isEmpty() && deferredTransactions.isEmpty())) {
            final Map<Boolean, List<PendingTransaction>> pending = getPendingTransactions().stream()
                    .collect(Collectors.partitioningBy(PendingTransaction::deferred));
            logPendingTransactions("All active transactions: {}", pending.get(false));
            logPendingTransactions("All deferred transactions: {}", pending.get(true));
        }
    }

    private static void logPendingTransactions(String format, List<PendingTransaction> transactions) {
        if (!transactions.isEmpty()) {
            LOGGER.debug(format, transactions.stream().map(PendingTransaction::toLogString).collect(Collectors.joining(", ")));
        }
    }

    /**
     * Abandons a single transaction identified by its transaction id.
     * <p>
     * The buffer is owned by the streaming thread, so this method must only be called from that thread.
     * Signal actions that call it must request synchronous invocation via
     * {@link io.debezium.pipeline.signal.actions.SignalAction#isSynchronous()}.
     *
     * @param transactionId the transaction id to abandon, must be in lowercase hex format
     * @return true if the transaction was found and abandoned, false otherwise
     * @throws InterruptedException if interrupted while performing cleanup
     */
    public boolean abandonTransactionById(String transactionId) throws InterruptedException {
        if (Strings.isNullOrEmpty(transactionId)) {
            LOGGER.warn("Abandon transaction requested with null/empty transaction id");
            return false;
        }
        if (!getTransactionCache().containsTransaction(transactionId)) {
            LOGGER.warn("Transaction '{}' not found in cache, cannot abandon", transactionId);
            return false;
        }

        final Transaction transaction = getTransactionCache().getAndRemoveTransaction(transactionId);
        if (transaction == null) {
            LOGGER.warn("Transaction '{}' was not present when attempting to abandon", transactionId);
            return false;
        }

        LOGGER.info("Manually abandoning transaction {} as requested", transactionId);
        try {
            cleanupAfterTransactionRemovedFromCache(transaction, true);
        }
        catch (Exception e) {
            LOGGER.error("Failed to cleanup after abandoning transaction {}", transactionId, e);
            getMetrics().incrementErrorCount();
            throw e;
        }

        getMetrics().addAbandonedTransactionId(transactionId);
        getMetrics().setActiveTransactionCount(getTransactionCache().getTransactionCount());
        getMetrics().setBufferedEventCount(getTransactionCache().getTransactionEvents());

        // Update oldest scn metric after manual abandonment
        getTransactionCache().getEldestTransactionScnDetailsInCache().ifPresentOrElse(
                scnDetails -> getMetrics().setOldestScnDetails(scnDetails.scn(), scnDetails.changeTime()),
                () -> getMetrics().setOldestScnDetails(Scn.NULL, null));

        if (!getEventDispatcher().heartbeatsEnabled()) {
            LOGGER.info("Heartbeats are not enabled, offsets will be updated on the next committed transaction");
        }

        LOGGER.info("Successfully dropped transaction '{}' from Oracle LogMiner buffer via manual request", transactionId);
        return true;
    }

    /**
     * Returns a snapshot of all transactions currently pending in the buffer, both the active transactions
     * held in the transaction cache and the deferred transactions that have not yet emitted any DML events.
     * The pending transaction list is ordered from oldest to newest by start SCN.
     * <p>
     * The buffer is owned by the streaming thread, so this method must only be called from that thread.
     * Signal actions that call it must request synchronous invocation via
     * {@link io.debezium.pipeline.signal.actions.SignalAction#isSynchronous()}.
     *
     * @return the pending transactions, oldest first, never {@code null}
     */
    public List<PendingTransaction> getPendingTransactions() {
        final List<PendingTransaction> pending = new ArrayList<>();

        getTransactionCache().transactions(stream -> stream
                .map(t -> new PendingTransaction(t.getTransactionId(), t.getStartScn(), t.getChangeTime(), t.getUserName(),
                        t.getClientId(), t.getRedoThreadId(), getTransactionEventCount(t), false))
                .forEach(pending::add));

        deferredTransactions.values().stream()
                .map(t -> new PendingTransaction(t.transactionId(), t.startScn(), t.changeTime(), t.userName(),
                        t.clientId(), t.redoThreadId(), 0, true))
                .forEach(pending::add);

        pending.sort(PendingTransaction.OLDEST_FIRST);
        return pending;
    }

    /**
     * A mining pass, from the query of a range to the end of its result set. A pass that fails part-way is discarded:
     * what it stored in the transactions still in progress is dropped and the read position bookkeeping is restored,
     * so that the next pass reads the same range again as if this one had never run. What the pass dispatched stays
     * dispatched: mining the range again skips a transaction the pass committed, as its commit is recorded in the
     * offsets' commit SCN and in the processed transactions.
     * <p>
     * The pass also remembers the transactions that it reported as superseded, so that each is reported once.
     */
    private final class MiningPass {

        private boolean active;
        private boolean discarded;
        private Scn startLastProcessedScn = Scn.NULL;
        private Instant startLastProcessedScnChangeTime;
        private final Set<String> reportedSupersededTransactions = new HashSet<>();

        /**
         * Starts the pass: the cache records the state of the transactions still in progress, and the read position
         * bookkeeping is saved.
         */
        void begin() {
            startLastProcessedScn = lastProcessedScn;
            startLastProcessedScnChangeTime = lastProcessedScnChangeTime;
            discarded = false;
            active = true;
            reportedSupersededTransactions.clear();
            getTransactionCache().beginBatch();
        }

        /**
         * Completes the pass after it read every row of its result set; it can no longer be discarded.
         */
        void complete() {
            active = false;
            getTransactionCache().completeBatch();
        }

        /**
         * Discards the pass, unless none is in progress. With deferred transaction starts, a transaction that the pass
         * added is deferred again: if the pass promoted it, its start is not mined again, and if the pass mined its
         * start, mining it again keeps the same deferred transaction.
         */
        void discard() {
            if (!active) {
                return;
            }

            final int eventsBefore = getTransactionCache().getTransactionEvents();
            final List<Transaction> removed = getTransactionCache().discardBatch();
            if (getConfig().isDeferredLogMinerTransactionStartBehaviorEnabled()) {
                for (Transaction transaction : removed) {
                    deferredTransactions.putIfAbsent(transaction.getTransactionId(), new DeferredTransaction(transaction.getTransactionId(),
                            transaction.getStartScn(), transaction.getChangeTime(), transaction.getUserName(), transaction.getClientId(),
                            transaction.getRedoThreadId()));
                }
            }

            lastProcessedScn = startLastProcessedScn;
            lastProcessedScnChangeTime = startLastProcessedScnChangeTime;
            active = false;
            discarded = true;

            getMetrics().setBufferedEventCount(getTransactionCache().getTransactionEvents());
            getMetrics().setActiveTransactionCount(getTransactionCache().getTransactionCount());
            LOGGER.debug("Discarded {} events stored by the failed mining pass.", eventsBefore - getTransactionCache().getTransactionEvents());
        }

        /**
         * Notes that a transaction's undo slot was found reused, see {@link #resolveTransactionId(LogMinerEventRow)}.
         *
         * @param transactionId the transaction whose end was missed, should not be {@code null}
         * @return whether this is the first time during the pass that the transaction is reported
         */
        boolean reportSuperseded(String transactionId) {
            return reportedSupersededTransactions.add(transactionId);
        }

        /**
         * @return whether the last pass was discarded, so that the same range is read again
         */
        boolean isDiscarded() {
            return discarded;
        }
    }

    /**
     * A helper records to return scn state after processing a batch.
     */
    @VisibleForTesting
    public record ProcessResult(Scn miningSessionStartScn, Scn readStartScn) {
    }
}
