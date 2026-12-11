/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.unbuffered;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.DebeziumException;
import io.debezium.common.annotation.Incubating;
import io.debezium.config.Configuration;
import io.debezium.connector.oracle.CommitScn;
import io.debezium.connector.oracle.OracleConnectorConfig;
import io.debezium.connector.oracle.OracleDatabaseSchema;
import io.debezium.connector.oracle.OraclePartition;
import io.debezium.connector.oracle.Scn;
import io.debezium.connector.oracle.jdbc.OracleConnectionFactory;
import io.debezium.connector.oracle.logminer.AbstractLogMinerStreamingChangeEventSource;
import io.debezium.connector.oracle.logminer.ColumnDictionaryChanges;
import io.debezium.connector.oracle.logminer.LogMinerChangeRecordEmitter;
import io.debezium.connector.oracle.logminer.LogMinerStreamingChangeEventSourceMetrics;
import io.debezium.connector.oracle.logminer.StatementGroupCommitConsumer;
import io.debezium.connector.oracle.logminer.StatementGroupCommitConsumer.SequenceSource;
import io.debezium.connector.oracle.logminer.events.DmlEvent;
import io.debezium.connector.oracle.logminer.events.EventType;
import io.debezium.connector.oracle.logminer.events.LogMinerEvent;
import io.debezium.connector.oracle.logminer.events.LogMinerEventRow;
import io.debezium.connector.oracle.logminer.events.RedoSqlDmlEvent;
import io.debezium.connector.oracle.logminer.parser.LogMinerDmlEntry;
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
 * An Oracle LogMiner {@link io.debezium.pipeline.source.spi.StreamingChangeEventSource} implementation that
 * relies on using Oracle LogMiner's {@code COMMITTED_DATA_ONLY} mode to capture changes without requiring
 * that the connector buffer large transactions.
 *
 * @author Chris Cranford
 */
@Incubating
public class UnbufferedLogMinerStreamingChangeEventSource extends AbstractLogMinerStreamingChangeEventSource {

    private static final Logger LOGGER = LoggerFactory.getLogger(UnbufferedLogMinerStreamingChangeEventSource.class);

    private final String miningQuery;
    private final boolean includeSql;
    private final StatementGroupCommitConsumer accumulator;
    private final List<LogMinerEventRow> ddlQueue = new ArrayList<>();
    // The changes to SYS.COL$ of the transaction being read, which come before or after its DDL
    private final ColumnDictionaryChanges columnDictionaryChanges = new ColumnDictionaryChanges();
    private String columnDictionaryTransactionId;
    private final ResumePositionProvider resumePositionProvider;

    private boolean skipCurrentTransaction = false;
    private ZoneOffset databaseOffset;
    private Scn lastCommitScn = Scn.NULL;

    private Scn eventCommitScn = Scn.NULL;

    public UnbufferedLogMinerStreamingChangeEventSource(OracleConnectorConfig connectorConfig,
                                                        OracleConnectionFactory connectionFactory,
                                                        EventDispatcher<OraclePartition, TableId> dispatcher,
                                                        ErrorHandler errorHandler,
                                                        Clock clock,
                                                        OracleDatabaseSchema schema,
                                                        Configuration jdbcConfig,
                                                        LogMinerStreamingChangeEventSourceMetrics metrics) {
        super(connectorConfig, connectionFactory, dispatcher, errorHandler, clock, schema, jdbcConfig, metrics);
        this.miningQuery = new UnbufferedLogMinerQueryBuilder(connectorConfig).getQuery();
        this.includeSql = connectorConfig.isLogMiningIncludeRedoSql();
        this.accumulator = new StatementGroupCommitConsumer(
                this::dispatchEvent,
                SequenceSource.LOGMINER_SEQUENCE,
                connectorConfig,
                schema,
                (table, column, event) -> reselectLobValue(table, column, event, eventCommitScn));
        this.resumePositionProvider = new ResumePositionProvider(connectorConfig, getJdbcConfiguration());
    }

    @Override
    protected void executeLogMiningStreaming() throws Exception {

        Scn upperBoundsScn = Scn.NULL;

        Scn minLogScn = getOffsetContext().getScn();
        Scn minCommitScn = getOffsetContext().getCommitScn().getMinCheckpointScn();

        if (minCommitScn.isNull()) {
            minCommitScn = minLogScn;
        }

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
                if (waitForRangeAvailabilityInArchiveLogs(minLogScn, upperBoundsScn)) {
                    break;
                }
            }

            final Instant batchStartTime = Instant.now();
            updateDatabaseTimeDifference();

            // This avoids the AtomicReference for each event as this value isn't updated
            // except once per iteration.
            databaseOffset = getMetrics().getDatabaseOffset();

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

            upperBoundsScn = calculateUpperBounds(minLogScn, currentScn);
            if (upperBoundsScn.isNull()) {
                LOGGER.debug("Delaying mining transaction logs by one iteration");
                pauseBetweenMiningSessions();
                continue;
            }

            upperBoundsScn = collectLogsAndFinalUpperBoundary(minLogScn, upperBoundsScn);
            if (!needsNewSession && hasSessionLogFilesChanged()) {
                endMiningSession();
                needsNewSession = true;
            }

            minLogScn = computeResumeScnAndUpdateOffsets(minLogScn, minCommitScn);
            getMetrics().setOffsetScn(minLogScn);

            if (needsNewSession) {
                if (needsConnectionRestart) {
                    prepareJdbcConnection(true);
                    needsConnectionRestart = false;
                }
                applyLogsToSession();
                needsNewSession = false;
                sessionActive = true;
            }

            if (startMiningSession(minLogScn, Scn.NULL, miningStartAttempts)) {
                miningStartAttempts = 1;
                minCommitScn = process(minCommitScn, upperBoundsScn);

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
                // Blocking snapshots will be based on the last commit flush
                // So we need to temporarily advance the SCN to that point.
                Scn currentOffsetScn = getOffsetContext().getScn();
                getOffsetContext().setScn(minCommitScn);

                executeBlockingSnapshot();

                // Now restore the old resume SCN position.
                getOffsetContext().setScn(currentOffsetScn);
            }
        }
    }

    @Override
    protected boolean isUsingCommittedDataOnly() {
        return true;
    }

    @Override
    public void close() {
        try {
            resumePositionProvider.close();
        }
        catch (Exception e) {
            LOGGER.warn("Failed to gracefully shutdown the resume position provider", e);
        }
    }

    @Override
    protected void discardMiningPass() {
        // The rows after the last dispatched event are read again. With LOB support, the accumulator may hold the
        // start of a statement whose remaining rows the pass did not reach; dispatching it when the rows arrive
        // again would emit the statement twice, the first time incomplete.
        accumulator.discard();
        skipCurrentTransaction = false;
    }

    @Override
    protected boolean isDispatchAllowedForDataChangeEvent(LogMinerEventRow event) {
        return !event.isRollbackFlag();
    }

    @Override
    protected void handleRowEvent(LogMinerEventRow event) throws SQLException, InterruptedException {
        resolveRowEvent(event, resolved -> enqueueEvent(event, resolved));
    }

    /**
     * Clears the positions that the changes to {@code SYS.COL$} of the transaction just read renumbered without a
     * schema change being applied with them, and forgets the changes.
     */
    private void completeColumnDictionaryChanges() {
        if (!columnDictionaryChanges.isEmpty()) {
            clearSegmentColumnIdsChangedWithoutSchemaChange(columnDictionaryChanges);
            columnDictionaryChanges.clear();
        }
        columnDictionaryTransactionId = null;
    }

    @Override
    protected void enqueueEvent(LogMinerEventRow event, LogMinerEvent dispatchedEvent) throws InterruptedException {
        getMetrics().calculateLagFromSource(event.getChangeTime());
        // Every event of the transaction carries its commit SCN, kept for LOB values that must be reselected
        eventCommitScn = event.getCommitScn();
        accumulator.accept(dispatchedEvent, event.getTransactionId());
    }

    @Override
    protected void executeDataChangeEventPreDispatchSteps(LogMinerEventRow event) throws InterruptedException {
        // If we receive a DML event within a transaction that contains DDL events, flush the DDL
        // events before processing the DML event.
        if (!ddlQueue.isEmpty()) {
            if (!event.getCommitScn().equals(getOffsetContext().getEventCommitScn())) {
                // Given that DDL events do not carry a COMMIT_SCN, overlay the DML's COMMIT_SCN
                // since its part of the same transaction.
                getOffsetContext().setEventCommitScn(event.getCommitScn());
            }
            dispatchSchemaChanges();
        }
    }

    /**
     * Recomputes the resume position, optionally updating the offsets if the resume position
     * changes from its prior value.
     *
     * @param resumeScn the current resume system change number, should not be {@code null}
     * @param commitScn the current commit system change number, should not be {@code null}
     * @return the next iteration's resume system change number, never {@code null}
     * @throws SQLException if a database exception occurs
     */
    private Scn computeResumeScnAndUpdateOffsets(Scn resumeScn, Scn commitScn) throws SQLException {
        final Scn computedResumeScn = resumePositionProvider.computeResumePositionFromLogs(
                resumeScn, commitScn, getCurrentLogFiles());

        if (!computedResumeScn.equals(resumeScn)) {
            LOGGER.debug("Advancing offset low-watermark scn to {}", computedResumeScn);
            getOffsetContext().setScn(computedResumeScn);
        }
        getOffsetContext().removeSnapshotPendingTransactionsIfSnapshotScnReached();

        return computedResumeScn;
    }

    private PreparedStatement createQueryStatement() throws SQLException {
        final PreparedStatement statement = getStreamingConnection().connection()
                .prepareStatement(miningQuery,
                        ResultSet.TYPE_FORWARD_ONLY,
                        ResultSet.CONCUR_READ_ONLY,
                        ResultSet.HOLD_CURSORS_OVER_COMMIT);
        statement.setQueryTimeout((int) getStreamingConnection().config().getQueryTimeout().toSeconds());
        return statement;
    }

    /**
     * Processes the Oracle LogMiner data between the specified bounds.
     *
     * @param minCommitScn mining range lower bounds SCN, should not be {@code null}
     * @param upperBoundsScn mining range upper bounds SCN, should not be {@code null}
     * @return the next iteration's lower bounds SCN, never {@code null}
     * @throws SQLException if a database exception occurred
     * @throws InterruptedException if the thread is interrupted
     */
    private Scn process(Scn minCommitScn, Scn upperBoundsScn) throws SQLException, InterruptedException {
        getBatchMetrics().reset();

        try (PreparedStatement statement = createQueryStatement()) {
            LOGGER.debug("Fetching results with COMMIT_SCN >= {} and < {}", minCommitScn, upperBoundsScn);
            statement.setFetchSize(getConfig().getQueryFetchSize());
            statement.setFetchDirection(ResultSet.FETCH_FORWARD);
            statement.setString(1, minCommitScn.toString());
            statement.setString(2, upperBoundsScn.toString());

            lastCommitScn = minCommitScn;

            getMetrics().setLastMiningFetchRange(minCommitScn, upperBoundsScn);

            executeAndProcessQuery(statement);

            if (!minCommitScn.equals(lastCommitScn)) {
                LOGGER.debug("Adjusting Min Commit SCN from {} to {}.", minCommitScn, lastCommitScn);
            }

            clearSchemaChangeQueue();

            dispatchHeartbeatEvent();

            return lastCommitScn;
        }
    }

    @Override
    protected void processEvent(LogMinerEventRow event) throws SQLException, InterruptedException {
        if (!columnDictionaryChanges.isEmpty() && !Objects.equals(event.getTransactionId(), columnDictionaryTransactionId)) {
            // The transaction of the changes ended without a COMMIT that the query returned, such as one of an
            // excluded user, and the rows of each committed transaction are returned together
            completeColumnDictionaryChanges();
        }

        if (isColumnDictionaryChange(event.getTableId())) {
            // Kept even when the transaction is skipped for its user or client, whose DDL is then not applied, so that
            // the positions it changes are cleared
            if (!event.isRollbackFlag() && !hasEventBeenProcessed(event) && !super.isEventSkipped(event) && !isEventIncludedInSnapshot(event)) {
                addColumnDictionaryChange(columnDictionaryChanges, event.getRedoSql());
                columnDictionaryTransactionId = event.getTransactionId();
            }
            return;
        }

        super.processEvent(event);

        // Regardless of whether events are processed, we should always update the lastCommitScn
        if (EventType.COMMIT.equals(event.getEventType())) {
            lastCommitScn = event.getCommitScn();

            // If the current transaction was marked skipped, reset it.
            // It's safe to do this for all commits because this implementation does not overlap
            // transactions, they're emitted in commit chronological order.
            skipCurrentTransaction = false;
        }
    }

    @Override
    protected boolean isEventSkipped(LogMinerEventRow event) {
        if (super.isEventSkipped(event)) {
            return true;
        }
        return skipCurrentTransaction || isEventIncludedInSnapshot(event) || isNonSchemaChangeEventSkipped(event);
    }

    @Override
    protected boolean hasEventBeenProcessed(LogMinerEventRow event) {
        // DDL events and their corresponding START events do not have a COMMIT_SCN value.
        // In such cases, we default to the event's SCN instead.
        final Scn scn = event.getCommitScn().isNull() ? event.getScn() : event.getCommitScn();
        if (getOffsetContext().getCommitScn().hasBeenHandled(event.getThread(), scn, event.getTransactionId())) {
            return true;
        }

        if (Objects.equals(getOffsetContext().getTransactionId(), event.getTransactionId())) {
            if (getOffsetContext().getTransactionSequence() != null) {
                return getOffsetContext().getTransactionSequence() >= event.getTransactionSequence();
            }
        }

        return false;
    }

    @Override
    protected void handleStartEvent(LogMinerEventRow event) {
        skipCurrentTransaction = false;

        if (!event.getCommitScn().isNull()) {
            final CommitScn offsetCommitScn = getOffsetContext().getCommitScn();
            if (offsetCommitScn.hasBeenHandled(event.getThread(), event.getCommitScn(), event.getTransactionId())) {
                // Transaction has already been fully handled, skip.
                LOGGER.info("Skipping transaction {} with SCN {}, already committed.", event.getTransactionId(), event.getScn());
                skipCurrentTransaction = true;
                return;
            }
        }

        // Check whether transaction should be skipped by USERNAME or CLIENT_ID field
        if (isUserNameSkipped(event.getUserName()) || isClientIdSkipped(event.getClientId())) {
            skipCurrentTransaction = true;
            return;
        }

        Loggings.logDebugAndTraceRecord(
                LOGGER,
                event,
                "Starting transaction {} with SCN {}",
                event.getTransactionId(),
                event.getScn());

        // For some events, START_TIMESTAMP may be null
        Instant startTime = event.getStartTime();
        if (startTime != null) {
            startTime = startTime.minusSeconds(databaseOffset.getTotalSeconds());
        }

        // For some events, COMMIT_TIMESTAMP may be null
        Instant commitTime = event.getCommitTime();
        if (commitTime != null) {
            commitTime = commitTime.minusSeconds(databaseOffset.getTotalSeconds());
        }

        // These are START specific attributes that must be recorded
        getOffsetContext().setStartScn(event.getScn());
        getOffsetContext().setRedoThread(event.getThread());
        getOffsetContext().setStartTime(startTime);
        getOffsetContext().setCommitTime(commitTime);
        getOffsetContext().setEventCommitScn(event.getCommitScn());
        getOffsetContext().setUserName(event.getUserName());
        getOffsetContext().setTransactionId(event.getTransactionId());
        getOffsetContext().setTransactionSequence(null);

        getMetrics().setActiveTransactionCount(1L);
    }

    @Override
    protected void handleCommitEvent(LogMinerEventRow event) throws InterruptedException {
        Loggings.logDebugAndTraceRecord(
                LOGGER,
                event,
                "Commit transaction {} at SCN {}.",
                event.getTransactionId(),
                event.getScn());

        final Instant commitStartTime = Instant.now();

        // These are COMMIT specific attributes that must be recorded
        getOffsetContext().getCommitScn().recordCheckpoint(event);
        getOffsetContext().setEventScn(event.getScn());
        getOffsetContext().setEventCommitScn(event.getScn());

        if (!ddlQueue.isEmpty()) {
            dispatchSchemaChanges();
        }
        completeColumnDictionaryChanges();

        final int numEvents = accumulator.getTotalEvents();
        accumulator.close();

        getEventDispatcher().dispatchTransactionCommittedEvent(getPartition(), getOffsetContext(), event.getChangeTime());

        getBatchMetrics().commitObserved();

        getMetrics().setActiveTransactionCount(0L);
        updateCommitMetrics(event, Duration.between(commitStartTime, Instant.now()), numEvents);
    }

    @Override
    protected void handleRollbackEvent(LogMinerEventRow event) throws InterruptedException {
        if (accumulator.getTotalEvents() == 0) {
            // Check if the accumulator has no events, and silently ignore rollback transaction with a warning.
            LOGGER.warn("A rollback transaction {} with SCN {} detected with no captured changes", event.getTransactionId(), event.getScn());
            getMetrics().incrementWarningCount();

            accumulator.close();
            return;
        }

        throw new DebeziumException(String.format("Potential Oracle LogMiner Bug - " +
                "Rollback transaction %s with SCN %s found emitted %d captured changes. " +
                "A re-snapshot may be required. Please review your topics populated by this transaction.",
                event.getTransactionId(), event.getScn().toString(), accumulator.getTotalEvents()));
    }

    @Override
    protected void handleSchemaChangeEvent(LogMinerEventRow event) {
        if (isSchemaChangeEventSkipped(event)) {
            return;
        }

        if (getOffsetContext().getCommitScn().hasEventScnBeenHandled(event)) {
            final Scn commitScn = getOffsetContext().getCommitScn().getCommitScnForRedoThread(event.getThread());
            LOGGER.trace("DDL skipped with SCN {} <= Commit SCN {} for thread {}: {}",
                    event.getScn(), commitScn, event.getThread(), Loggings.maybeRedactSensitiveData(event));
            return;
        }

        if (!Strings.isNullOrBlank(event.getTableName())) {
            Loggings.logDebugAndTraceRecord(LOGGER, event, "Processing DDL event with SCN {}: {}",
                    event.getScn(), event.getRedoSql());

            // In transactions that wrap DDL operations, the START and DDL event markers do not carry
            // START_SCN, START_TIMESTAMP, COMMIT_SCN, nor COMMIT_TIMESTAMP values. If we emit the
            // DDL immediately, this leads to issues with synchronization points. So instead, all
            // DDL events within the transaction scope are delayed until the COMMIT.
            ddlQueue.add(event);
        }
    }

    @Override
    protected void handleReplicationMarkerEvent(LogMinerEventRow event) {
        // Normally we would do something with this; however this can be safely ignored.
        LOGGER.trace("Skipped GoldenGate replication marker event: {}", Loggings.maybeRedactSensitiveData(event));
    }

    @Override
    protected void handleTruncateEvent(LogMinerEventRow event) throws InterruptedException {
        try {
            final Table table = getTableForDataEvent(event);
            if (table != null) {
                LOGGER.debug("Dispatching TRUNCATE event for table '{}' with SCN {}", table.id(), event.getScn());

                final LogMinerDmlEntry parsedEvent = parseTruncateEvent(event);

                // Truncate events are wrapped in START/COMMIT markers
                getOffsetContext().getCommitScn().recordCheckpoint(event);
                // getOffsetContext().setScn(event.getScn());
                getOffsetContext().setEventScn(event.getScn());
                getOffsetContext().setRedoThread(event.getThread());
                getOffsetContext().setRsId(event.getRsId());
                getOffsetContext().setRowId("");
                getOffsetContext().setTransactionId(event.getTransactionId());
                getOffsetContext().setTransactionSequence(event.getTransactionSequence());

                if (includeSql) {
                    getOffsetContext().setRedoSql(event.getRedoSql());
                }

                getEventDispatcher().dispatchDataChangeEvent(
                        getPartition(),
                        table.id(),
                        new LogMinerChangeRecordEmitter(
                                getConfig(),
                                getPartition(),
                                getOffsetContext(),
                                Envelope.Operation.TRUNCATE,
                                parsedEvent.getOldValues(),
                                parsedEvent.getNewValues(),
                                table,
                                getSchema(),
                                getClock()));
            }
        }
        catch (SQLException e) {
            LOGGER.warn("Failed to process truncate event", e);
            getMetrics().incrementWarningCount();
        }
        finally {
            if (includeSql) {
                getOffsetContext().setRedoSql("");
            }
        }
    }

    @Override
    protected boolean isNoDataProcessedInBatchAndAtEndOfArchiveLogs() {
        return !getMetrics().getBatchMetrics().hasProcessedAnyTransactions();
    }

    /**
     * Handles the dispatch of events added to the {@link #accumulator}.
     *
     * @param event the event to be dispatched, never {@code null}
     * @param eventTrxId the event's transaction identifier
     * @param eventTrxSeq the event's transaction sequence
     * @throws InterruptedException if the thread is interrupted
     */
    protected void dispatchEvent(LogMinerEvent event, String eventTrxId, long eventTrxSeq) throws InterruptedException {
        // NOTE:
        // When using the unbuffered mode, we rely on the LogMinerEvent's TransactionSequence value, which is
        // guaranteed to have the right value rather than using the synthetic eventIndex Debezium generates.
        // This makes sure that if the connector configuration is changed, such as a table added or removed
        // from the include list, the sequence is unaffected and the restart position is always the same.

        if (event instanceof DmlEvent dmlEvent) {
            final int databaseOffsetSeconds = databaseOffset.getTotalSeconds();

            getMetrics().calculateLagFromSource(dmlEvent.getChangeTime());

            // Set per-event details
            getOffsetContext().setEventScn(dmlEvent.getScn());
            getOffsetContext().setTransactionId(eventTrxId);
            getOffsetContext().setTransactionSequence(eventTrxSeq);
            getOffsetContext().setSourceTime(dmlEvent.getChangeTime().minusSeconds(databaseOffsetSeconds));
            getOffsetContext().setTableId(dmlEvent.getTableId());
            getOffsetContext().setRsId(dmlEvent.getRsId());
            getOffsetContext().setRowId(dmlEvent.getRowIdAsString());

            if (event instanceof RedoSqlDmlEvent redoDmlEvent) {
                getOffsetContext().setRedoSql(redoDmlEvent.getRedoSql());
            }

            getEventDispatcher().dispatchDataChangeEvent(
                    getPartition(),
                    dmlEvent.getTableId(),
                    new LogMinerChangeRecordEmitter(
                            getConfig(),
                            getPartition(),
                            getOffsetContext(),
                            dmlEvent.getEventType(),
                            dmlEvent.getOldValues(),
                            dmlEvent.getNewValues(),
                            getSchema().tableFor(dmlEvent.getTableId()),
                            getSchema(),
                            Clock.system()));
        }

        getOffsetContext().setRedoSql(null);
    }

    /**
     * Handles dispatching any queue schema changes.
     *
     * @throws InterruptedException if the thread is interrupted
     */
    private void dispatchSchemaChanges() throws InterruptedException {
        for (LogMinerEventRow event : ddlQueue) {
            dispatchSchemaChangeEventInternal(event, columnDictionaryChanges);
        }
        ddlQueue.clear();
    }

    /**
     * Clears any pending schema changes that were not yet dispatched.
     * <p>
     * In situations where the upper boundary splits a transaction that contains DDL events where the COMMIT
     * event is not processed, the DDL queue will be repopulated on the next iteration. In this case, the
     * queue needs to be emptied to avoid emitting multiple copies of the event when processing the COMMIT.
     */
    private void clearSchemaChangeQueue() {
        // todo: what prevents tracking DDL change events by transaction + sequence like DML events?
        if (!ddlQueue.isEmpty()) {
            LOGGER.debug("Cleared uncommitted DDL change queue");
            ddlQueue.forEach(event -> {
                Loggings.logDebugAndTraceRecord(
                        LOGGER,
                        event,
                        "\tTransaction {} SCN {}: {}",
                        event.getTransactionId(),
                        event.getScn(),
                        event.getRedoSql());
            });
            ddlQueue.clear();
        }
        columnDictionaryChanges.clear();
        columnDictionaryTransactionId = null;
    }
}
