/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer;

import java.math.BigInteger;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.text.DecimalFormat;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.DebeziumException;
import io.debezium.annotation.VisibleForTesting;
import io.debezium.config.Configuration;
import io.debezium.connector.oracle.CommitScn;
import io.debezium.connector.oracle.OracleConnection;
import io.debezium.connector.oracle.OracleConnection.NonRelationalTableException;
import io.debezium.connector.oracle.OracleConnectorConfig;
import io.debezium.connector.oracle.OracleDatabaseSchema;
import io.debezium.connector.oracle.OracleOffsetContext;
import io.debezium.connector.oracle.OraclePartition;
import io.debezium.connector.oracle.OracleSchemaChangeEventEmitter;
import io.debezium.connector.oracle.OracleValueConverters;
import io.debezium.connector.oracle.RedoThreadState;
import io.debezium.connector.oracle.RedoThreadState.RedoThread;
import io.debezium.connector.oracle.Scn;
import io.debezium.connector.oracle.TruncateReceiver;
import io.debezium.connector.oracle.jdbc.CaptureMode;
import io.debezium.connector.oracle.jdbc.OracleConnectionFactory;
import io.debezium.connector.oracle.logminer.LogFileCollector.LogFilesResult;
import io.debezium.connector.oracle.logminer.LogFileSessionSelector.SessionLogSelection;
import io.debezium.connector.oracle.logminer.LogMinerStreamingChangeEventSourceMetrics.BatchMetrics;
import io.debezium.connector.oracle.logminer.events.DmlEvent;
import io.debezium.connector.oracle.logminer.events.EventType;
import io.debezium.connector.oracle.logminer.events.ExtendedStringBeginEvent;
import io.debezium.connector.oracle.logminer.events.ExtendedStringWriteEvent;
import io.debezium.connector.oracle.logminer.events.LobEraseEvent;
import io.debezium.connector.oracle.logminer.events.LobWriteEvent;
import io.debezium.connector.oracle.logminer.events.LogMinerEvent;
import io.debezium.connector.oracle.logminer.events.LogMinerEventRow;
import io.debezium.connector.oracle.logminer.events.RedoSqlDmlEvent;
import io.debezium.connector.oracle.logminer.events.RowIdCodec;
import io.debezium.connector.oracle.logminer.events.SelectLobLocatorEvent;
import io.debezium.connector.oracle.logminer.events.XmlBeginEvent;
import io.debezium.connector.oracle.logminer.events.XmlEndEvent;
import io.debezium.connector.oracle.logminer.events.XmlWriteEvent;
import io.debezium.connector.oracle.logminer.logwriter.CommitLogWriterFlushStrategy;
import io.debezium.connector.oracle.logminer.logwriter.LogWriterFlushStrategy;
import io.debezium.connector.oracle.logminer.logwriter.RacCommitLogWriterFlushStrategy;
import io.debezium.connector.oracle.logminer.logwriter.ReadOnlyLogWriterFlushStrategy;
import io.debezium.connector.oracle.logminer.parser.DmlParserException;
import io.debezium.connector.oracle.logminer.parser.ExtendedStringParser;
import io.debezium.connector.oracle.logminer.parser.ExtendedStringWriteParser;
import io.debezium.connector.oracle.logminer.parser.LobWriteParser;
import io.debezium.connector.oracle.logminer.parser.LobWriteParser.LobWrite;
import io.debezium.connector.oracle.logminer.parser.LogMinerColumnResolverDmlParser;
import io.debezium.connector.oracle.logminer.parser.LogMinerDmlEntry;
import io.debezium.connector.oracle.logminer.parser.LogMinerDmlEntryImpl;
import io.debezium.connector.oracle.logminer.parser.LogMinerDmlParser;
import io.debezium.connector.oracle.logminer.parser.SelectLobParser;
import io.debezium.connector.oracle.logminer.parser.XmlBeginParser;
import io.debezium.connector.oracle.logminer.parser.XmlWriteParser;
import io.debezium.jdbc.JdbcConfiguration;
import io.debezium.pipeline.ErrorHandler;
import io.debezium.pipeline.EventDispatcher;
import io.debezium.pipeline.monitor.OffsetActivityMonitor;
import io.debezium.pipeline.monitor.OffsetActivityMonitorService;
import io.debezium.pipeline.source.snapshot.incremental.SignalBasedIncrementalSnapshotContext;
import io.debezium.pipeline.source.spi.StreamingChangeEventSource;
import io.debezium.relational.Attribute;
import io.debezium.relational.Column;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import io.debezium.relational.Tables;
import io.debezium.text.ParsingException;
import io.debezium.util.Clock;
import io.debezium.util.LRUCacheMap;
import io.debezium.util.Loggings;
import io.debezium.util.Metronome;
import io.debezium.util.Stopwatch;
import io.debezium.util.Strings;

/**
 * An abstract implementation of the {@link StreamingChangeEventSource} for Oracle LogMiner, that is the basis
 * for both the buffered and unbuffered adapter implementations.
 *
 * @author Chris Cranford
 */
public abstract class AbstractLogMinerStreamingChangeEventSource
        implements StreamingChangeEventSource<OraclePartition, OracleOffsetContext> {

    private static final Logger LOGGER = LoggerFactory.getLogger(AbstractLogMinerStreamingChangeEventSource.class);

    private static final String NO_REDO_SQL_FOR_TEMPORARY_TABLES = "/* No SQL_REDO for temporary tables */";

    private static final int MINING_START_RETRIES = 5;
    private static final int MINING_PASS_ATTEMPTS = 5;

    // The errors raised when a mined log changes after the logs were collected, which a new mining session resolves
    private static final Set<Integer> MINING_PASS_LOG_ERRORS = Set.of(
            308, // ORA-00308 cannot open archived log, an online log renamed by a log switch with dynamic names
            310, // ORA-00310 archived log contains sequence *; sequence * required, an online log reused
            1368); // ORA-01368 redo log file header mismatch, an online log reused with static names

    private static final int MAXIMUM_NAME_LENGTH = 30;
    private static final Long SMALL_REDO_LOG_WARNING = 524_288_000L;

    /** Parts of a recycle bin name: the prefix, the end of the encoded unique identifier and the version of the name */
    private static final String RECYCLE_BIN_NAME_PREFIX = "BIN$";
    private static final String RECYCLE_BIN_NAME_SUFFIX = "==$0";
    private static final int RECYCLE_BIN_NAME_LENGTH = 30;

    /** Prefix of the name of a table that was dropped and purged, the object id of the table follows */
    private static final String OBJECT_ID_NAME_PREFIX = "OBJ# ";

    /** How many names or objects of dropped tables are remembered, each one saves a query or repeated warnings */
    private static final int DROPPED_TABLE_CACHE_SIZE = 10_000;
    private static final long RECYCLE_BIN_RETRY_MS = 60_000L;

    private final OracleConnectorConfig connectorConfig;
    private final OracleConnectionFactory connectionFactory;
    private final OracleConnection streamingConnection;
    private OracleConnection lookupConnection;
    /** Whether the incarnation was read since the mining session was started */
    private boolean incarnationRead;
    private boolean unknownIncarnationLogged;
    // private final OracleConnection jdbcConnection;
    private final EventDispatcher<OraclePartition, TableId> dispatcher;
    private final ErrorHandler errorHandler;
    private final Clock clock;
    private final OracleDatabaseSchema schema;
    private final LogMinerStreamingChangeEventSourceMetrics metrics;
    private final JdbcConfiguration jdbcConfiguration;
    private final LogFileCollector logCollector;
    private final LogMinerSessionContext sessionContext;
    private final LogMinerDmlParser dmlParser;
    private final LogMinerColumnResolverDmlParser reconstructColumnDmlParser;
    private final SelectLobParser selectLobParser;
    private final ExtendedStringParser extendedStringParser;
    private final XmlBeginParser xmlBeginParser;
    private final Tables.TableFilter tableFilter;
    private final LRUCacheMap<Long, PrimaryObjectLookup> primaryObjectLookups;
    private final List<String> archiveDestinationNames;
    private final LogMinerColumnIndexes columnIndexes;
    private final OffsetActivityMonitorService offsetActivityMonitorService;

    /** Tables of recycle bin names that were already resolved */
    private final LRUCacheMap<String, RecycleBinTable> recycleBinTables = new LRUCacheMap<>(DROPPED_TABLE_CACHE_SIZE);

    /** Recycle bin names whose skipped changes were already warned about */
    private final LRUCacheMap<String, Boolean> warnedRecycleBinNames = new LRUCacheMap<>(DROPPED_TABLE_CACHE_SIZE);

    /** Recycle bin names for which the lookup found nothing or failed, with the time when it is repeated */
    private final LRUCacheMap<String, Long> recycleBinRetryTimes = new LRUCacheMap<>(DROPPED_TABLE_CACHE_SIZE);

    /** Object ids that the connector does not know and already warned about, a rename can make them known later */
    private final LRUCacheMap<Long, Boolean> warnedUnresolvedObjectIds = new LRUCacheMap<>(DROPPED_TABLE_CACHE_SIZE);

    /** Object ids of captured tables that are not recovered and were already warned about */
    private final LRUCacheMap<Long, Boolean> warnedNotRecoveredObjectIds = new LRUCacheMap<>(DROPPED_TABLE_CACHE_SIZE);

    /**
     * Object ids of captured tables with a change that does not match the model. All later changes of such a table are
     * skipped, so the ids must not be evicted. There is at most one for each captured table.
     */
    private final Set<Long> unreadableDroppedObjectIds = new HashSet<>();

    /** Tables whose column types were already checked for the dropped table recovery */
    private final LRUCacheMap<TableId, CheckedTable> checkedTables = new LRUCacheMap<>(DROPPED_TABLE_CACHE_SIZE);

    private int incompleteMiningPasses = 0;
    private boolean miningPassIncomplete = false;
    private List<LogFile> currentLogFiles;
    private List<LogFile> sessionLogFiles;
    private RedoThreadState currentRedoThreadState;
    private LogFileSessionSelector logFileSessionSelector;
    private boolean sessionLogFilesChanged = false;
    private List<BigInteger> currentRedoLogSequences;
    private OracleOffsetContext effectiveOffset;
    private OraclePartition partition;
    private ChangeEventSourceContext context;
    private long currentSleepTime;
    private OffsetActivityMonitor<OraclePartition, OracleOffsetContext> offsetActivityMonitor;

    public AbstractLogMinerStreamingChangeEventSource(OracleConnectorConfig connectorConfig,
                                                      OracleConnectionFactory connectionFactory,
                                                      EventDispatcher<OraclePartition, TableId> dispatcher,
                                                      ErrorHandler errorHandler,
                                                      Clock clock,
                                                      OracleDatabaseSchema schema,
                                                      Configuration jdbcConfig,
                                                      LogMinerStreamingChangeEventSourceMetrics metrics) {
        this.connectorConfig = connectorConfig;
        this.connectionFactory = connectionFactory;
        this.primaryObjectLookups = new LRUCacheMap<>(connectorConfig.getObjectIdToTableIdCacheSize());
        this.streamingConnection = connectionFactory.streamingConnectionFactory().mainConnection();
        this.dispatcher = dispatcher;
        this.errorHandler = errorHandler;
        this.clock = clock;
        this.schema = schema;
        this.metrics = metrics;
        this.jdbcConfiguration = JdbcConfiguration.adapt(jdbcConfig);
        this.logCollector = new LogFileCollector(connectorConfig, streamingConnection);
        this.sessionContext = new LogMinerSessionContext(streamingConnection, connectorConfig.getLogMiningStrategy(),
                connectorConfig.getLogMiningPathToDictionary());
        this.dmlParser = new LogMinerDmlParser(connectorConfig);
        this.reconstructColumnDmlParser = new LogMinerColumnResolverDmlParser(connectorConfig);
        this.selectLobParser = new SelectLobParser();
        this.extendedStringParser = new ExtendedStringParser();
        this.xmlBeginParser = new XmlBeginParser();
        this.tableFilter = connectorConfig.getTableFilters().dataCollectionFilter();
        this.archiveDestinationNames = connectorConfig.getArchiveDestinationNameResolver().getDestinationNames(streamingConnection);
        this.columnIndexes = LogMinerColumnIndexes.fromConfig(connectorConfig);
        this.offsetActivityMonitorService = OffsetActivityMonitorService.lookup(connectorConfig.getServiceRegistry());
    }

    @Override
    public void init(OracleOffsetContext offsetContext) throws InterruptedException {
        this.effectiveOffset = offsetContext == null ? emptyContext() : offsetContext;
    }

    @Override
    public OracleOffsetContext getOffsetContext() {
        return effectiveOffset;
    }

    @Override
    public void execute(ChangeEventSourceContext context, OraclePartition partition, OracleOffsetContext offsetContext)
            throws InterruptedException {
        try {
            // Set these first as this state is needed by later code calls during streaming
            this.effectiveOffset = offsetContext;
            this.partition = partition;
            this.context = context;
            this.logFileSessionSelector = resolveLogFileSessionSelector(connectorConfig);

            // perform various pre-streaming initialization steps
            prepareJdbcConnection(false);
            checkDatabaseAndTableState();
            logOnlineRedoLogSizes();

            final Scn offsetScn = getOffsetContext().getScn();
            final Scn snapshotScn = getOffsetContext().getSnapshotScn();
            final Scn firstScn = getFirstScnAvailableInLogs();

            if (offsetScn.compareTo(snapshotScn) == 0) {
                // This is the initial run of the streaming change event source.
                // We need to compute the correct start offset for mining. That is not the snapshot offset,
                // but the start offset of the oldest transaction that was still pending when the snapshot
                // was taken.
                final Scn startScn = computeStartScnForFirstMiningSession(firstScn, offsetScn, snapshotScn);
                getOffsetContext().setScn(startScn);
            }

            // Fail-fast check: makes sure the offset SCN is still available in the logs
            if (offsetScn.compareTo(firstScn.subtract(Scn.ONE)) < 0) {
                // offsetScn is the exclusive lower bound, so must be >= (firstScn - 1)
                throw new DebeziumException("Online REDO LOG files or archive log files do not contain the offset scn " +
                        offsetScn + ". Please perform a new snapshot.");
            }

            if (isArchiveLogOnlyModeAndScnIsNotAvailable(getOffsetContext().getScn())) {
                // This implies that a connector shutdown was requested before the offset's SCN was
                // available in the archive logs to start the mining session.
                return;
            }

            executeLogMiningStreaming();
        }
        catch (Throwable throwable) {
            LOGGER.error("LogMiner session stopped due to an error.", throwable);
            metrics.incrementErrorCount();
            errorHandler.setProducerThrowable(throwable);
        }
        finally {
            closeLookupConnection();
            LOGGER.info("Streaming metrics at shutdown: {}", metrics);
            LOGGER.info("Offsets as shutdown: {}", offsetContext);
        }
    }

    /**
     * Reads the value a LOB column had when the transaction committed, for a row that was written through
     * a LOB locator and for which the events of the transaction do not supply the whole value.
     *
     * @param table the table, should not be {@code null}
     * @param column the LOB column, should not be {@code null}
     * @param event the locator event of the write, should not be {@code null}
     * @param commitScn the transaction's commit system change number, may be {@code null}
     * @return the value, or {@link OracleValueConverters#UNAVAILABLE_VALUE} if it cannot be read
     */
    protected Object reselectLobValue(Table table, Column column, DmlEvent event, Scn commitScn) {
        if (commitScn == null || commitScn.isNull()) {
            return OracleValueConverters.UNAVAILABLE_VALUE;
        }

        final String rowId = RowIdCodec.decode(event.getRowId());
        final Object[] value = { OracleValueConverters.UNAVAILABLE_VALUE };
        try {
            final boolean found = getLookupConnection().reselectColumnsByRowId(table, List.of(column.name()), rowId, commitScn,
                    rs -> value[0] = column.jdbcType() == Types.BLOB ? rs.getBytes(1) : rs.getString(1));
            if (!found) {
                LOGGER.warn("Cannot reselect column '{}' of table '{}', the row {} does not exist at SCN {}; emitting unavailable value.",
                        column.name(), table.id(), rowId, commitScn);
            }
        }
        catch (SQLException e) {
            LOGGER.warn("Cannot reselect column '{}' of table '{}' for row {} at SCN {}; emitting unavailable value.",
                    column.name(), table.id(), rowId, commitScn, e);
        }
        return value[0];
    }

    @VisibleForTesting
    protected OracleConnection getLookupConnection() throws SQLException {
        // The streaming connection is busy with the mining session, and is not in the pluggable database.
        // This connection also serves the recycle bin lookups and reads the incarnation of the pluggable database.
        if (lookupConnection == null) {
            lookupConnection = new OracleConnection(getConfig(), false);
        }
        if (!lookupConnection.isConnected()) {
            lookupConnection.connection();
            if (isUsingPluggableDatabase()) {
                lookupConnection.setSessionToPdb(getConfig().getPdbName());
            }
        }
        return lookupConnection;
    }

    private void closeLookupConnection() {
        if (lookupConnection != null) {
            try {
                lookupConnection.close();
            }
            catch (SQLException e) {
                LOGGER.warn("Failed to close the connection used for LOB values and recycle bin lookups.", e);
            }
            lookupConnection = null;
        }
    }

    /**
     * Executes the unique mining logic for the implementation.
     *
     * @throws Exception if an error is thrown
     */
    protected abstract void executeLogMiningStreaming() throws Exception;

    /**
     * Provides an adapter-specific way to process a specific event from the event handlers.
     *
     * @param event the original LogMiner JDBC event row, should not be {@code null}
     * @param dispatchedEvent the constructed event to be dispatched, should not be {@code null}
     * @throws InterruptedException if the thread is interrupted
     */
    protected abstract void enqueueEvent(LogMinerEventRow event, LogMinerEvent dispatchedEvent) throws InterruptedException;

    /**
     * Handles a row that carries change data: a DML row, or a LOB, XML, or extended string row. An implementation
     * either resolves the row right away with {@link #resolveRowEvent}, or keeps it to resolve later.
     *
     * @param event the event, should not be {@code null}
     * @throws SQLException if a database exception is thrown
     * @throws InterruptedException if the thread is interrupted
     */
    protected abstract void handleRowEvent(LogMinerEventRow event) throws SQLException, InterruptedException;

    /**
     * Receives the events that {@link #resolveRowEvent} produces from a row.
     */
    @FunctionalInterface
    protected interface RowEventReceiver {
        void accept(LogMinerEvent event) throws InterruptedException;
    }

    /**
     * Handles processing {@code DDL} operations that perform {@code TRUNCATE} statements.
     *
     * @param event the event, should not be {@code null}
     * @throws InterruptedException if the thread is interrupted
     */
    protected abstract void handleTruncateEvent(LogMinerEventRow event) throws InterruptedException;

    protected ChangeEventSourceContext getContext() {
        return context;
    }

    protected LogMinerSessionContext getLogMinerContext() {
        return sessionContext;
    }

    protected OraclePartition getPartition() {
        return partition;
    }

    protected EventDispatcher<OraclePartition, TableId> getEventDispatcher() {
        return dispatcher;
    }

    protected OracleDatabaseSchema getSchema() {
        return schema;
    }

    protected Clock getClock() {
        return clock;
    }

    protected OracleConnectorConfig getConfig() {
        return connectorConfig;
    }

    protected JdbcConfiguration getJdbcConfiguration() {
        return jdbcConfiguration;
    }

    protected OracleConnection getStreamingConnection() {
        return streamingConnection;
    }

    protected LogMinerStreamingChangeEventSourceMetrics getMetrics() {
        return metrics;
    }

    protected BatchMetrics getBatchMetrics() {
        return metrics.getBatchMetrics();
    }

    protected boolean isUsingPluggableDatabase() {
        return !Strings.isNullOrBlank(connectorConfig.getPdbName());
    }

    /**
     * @deprecated to be removed in Debezium 3.7
     */
    @Deprecated
    protected boolean isUsingCatalogInRedoStrategy() {
        return OracleConnectorConfig.LogMiningStrategy.CATALOG_IN_REDO.equals(connectorConfig.getLogMiningStrategy());
    }

    /**
     * Whether changes of tables dropped before their redo was mined are recovered, see
     * {@link OracleConnectorConfig#LOG_MINING_DROPPED_TABLE_RECOVERY}.
     */
    protected boolean isDroppedTableRecovery() {
        return connectorConfig.isLogMiningDroppedTableRecovery();
    }

    /**
     * Whether a dictionary mismatch (STATUS=2) of the given event is expected and handled, which is the case
     * when the strategy allows the dictionary to drift from the redo and, with the dropped table recovery, for
     * changes of a dropped table (named {@code OBJ# <id>} or {@code BIN$...}).
     */
    protected boolean isDictionaryMismatchTolerated(LogMinerEventRow event) {
        return isDictionaryMismatchPossible() || (isDroppedTableRecovery() && isObjectIdName(event.getTableName()));
    }

    protected boolean isDictionaryMismatchPossible() {
        return connectorConfig.getLogMiningStrategy().isDictionaryMismatchPossible();
    }

    protected boolean isUsingCommittedDataOnly() {
        return false;
    }

    protected List<LogFile> getCurrentLogFiles() {
        return currentLogFiles;
    }

    protected boolean hasSessionLogFilesChanged() {
        return sessionLogFilesChanged;
    }

    protected List<LogFile> getSessionLogFiles() {
        return sessionLogFiles;
    }

    @Override
    public Optional<OffsetActivityMonitor<OraclePartition, OracleOffsetContext>> getOffsetActivityMonitor() {
        if (offsetActivityMonitor == null) {
            offsetActivityMonitor = new LogMinerOffsetActivityMonitor(
                    connectorConfig.getOffsetActivityMonitorInterval(),
                    getMetrics(),
                    this::getActiveTransactionIds);
        }
        return Optional.of(offsetActivityMonitor);
    }

    protected void executeBlockingSnapshot() throws InterruptedException {
        LOGGER.info("Streaming will now pause");
        context.streamingPaused();
        context.waitSnapshotCompletion();
        LOGGER.info("Streaming resumed");
    }

    /**
     * Advances the JDBC {@link ResultSet} to the next row, while also tracking the time taken by advancing
     * the result set and placing that detail into the connector's metrics.
     * <p>
     * A pass whose result set fails to advance is incomplete, see {@link #handleIncompleteMiningPass(SQLException)}.
     *
     * @param resultSet the result set, should not be {@code null}
     * @return true if there is another row available, false if the result set is exhausted
     * @throws SQLException if advancing the result set failed
     */
    protected boolean hasNextWithMetricsUpdate(ResultSet resultSet) throws SQLException {
        final Instant start = Instant.now();
        boolean result = false;
        try {
            if (resultSet.next()) {
                getMetrics().setLastResultSetNextDuration(Duration.between(start, Instant.now()));
                result = true;
            }
            else {
                // The pass completed, so the next failure starts a new count
                incompleteMiningPasses = 0;
            }
        }
        catch (SQLException e) {
            handleIncompleteMiningPass(e);
        }
        return result;
    }

    /**
     * Handles a mining pass whose query or result set failed, so that the pass is incomplete. What the pass stored is
     * discarded first, see {@link #discardMiningPass()}. When the failure is a redo log that changed after the logs were
     * collected ({@code ORA-00308}, {@code ORA-00310} or {@code ORA-01368}), the pass is treated as exhausted and
     * {@link #isMiningPassIncomplete()} tells the outer loop to start a new mining session, with the logs collected
     * again, and to read the same range again. This happens when a log switch renames or reuses an online redo log,
     * for example while the log writer is slow, between collecting the logs and LogMiner reading them.
     * The retry is bounded: when {@link #MINING_PASS_ATTEMPTS} consecutive passes have failed this way without one
     * reaching the end of its result set, the error is thrown. Any other failure is thrown at once.
     *
     * @param e the failure, should not be {@code null}
     * @throws SQLException the failure, unless the pass is to be read again
     */
    private void handleIncompleteMiningPass(SQLException e) throws SQLException {
        miningPassIncomplete = true;
        // The pass is incomplete whatever happens next, so what it stored is dropped first
        discardMiningPass();
        if (!isMiningPassLogError(e)) {
            throw e;
        }
        if (++incompleteMiningPasses >= MINING_PASS_ATTEMPTS) {
            LOGGER.error("The mining pass failed {} consecutive times, the range is not read again.", incompleteMiningPasses, e);
            throw e;
        }
        LOGGER.warn("The mining pass was aborted by '{}', the range will be read again (attempt {}/{}).",
                e.getMessage(), incompleteMiningPasses, MINING_PASS_ATTEMPTS);
    }

    private static boolean isMiningPassLogError(SQLException e) {
        // The vendor code of the first error, which the message follows with any errors it caused
        if (MINING_PASS_LOG_ERRORS.contains(e.getErrorCode())) {
            return true;
        }
        // The message starts with the same error, should the vendor code not have been passed on
        final String message = e.getMessage();
        return message != null && MINING_PASS_LOG_ERRORS.stream().anyMatch(code -> message.startsWith(String.format("ORA-%05d", code)));
    }

    /**
     * @return whether the last mining pass failed part-way and is to be read again, in which case the outer loop starts
     *         a new mining session so that the logs are collected again
     */
    protected boolean isMiningPassIncomplete() {
        return miningPassIncomplete;
    }

    /**
     * Called when the query or result set of a mining pass fails, before the failure is handled: the pass is incomplete.
     * An adapter that stores what a pass reads drops it here, so that the same range can be read again without
     * storing a row twice. An adapter that dispatches as it reads drops what it holds back for the events that follow.
     * The default does nothing.
     */
    protected void discardMiningPass() {
    }

    /**
     * Executes the prepared statement's query and processes the result set.
     *
     * @param statement the prepared statement to execute, should not be {@code null}
     * @throws SQLException if a database error occurs
     * @throws InterruptedException if the thread is interrupted
     */
    protected void executeAndProcessQuery(PreparedStatement statement) throws SQLException, InterruptedException {
        final Instant queryStartTime = Instant.now();
        miningPassIncomplete = false;

        final ResultSet query;
        try {
            query = statement.executeQuery();
        }
        catch (SQLException e) {
            // Nothing was read, but LogMiner validates the logs when the query starts
            handleIncompleteMiningPass(e);
            return;
        }

        try (ResultSet resultSet = query) {
            getMetrics().setLastDurationOfFetchQuery(Duration.between(queryStartTime, Instant.now()));

            final Instant startProcessTime = Instant.now();

            while (getContext().isRunning() && hasNextWithMetricsUpdate(resultSet)) {
                getBatchMetrics().rowObserved();

                final LogMinerEventRow event = LogMinerEventRow.fromResultSet(resultSet, schema, columnIndexes);
                processEvent(event);
            }

            getBatchMetrics().updateStreamingMetrics();

            // This is purposely buried inside this method so that the initial delay waiting for
            // archive log only mode to advanced into the streaming loop does not create any
            // false-positive on the first mining iteration.
            offsetActivityMonitorService.pulse(partition, getOffsetContext());

            LOGGER.debug("{}.", getBatchMetrics());
            LOGGER.debug("Processed in {} ms. Lag {}. Active Transactions: {}. Offsets: {}",
                    Duration.between(startProcessTime, Instant.now()),
                    getMetrics().getLagFromSourceInMilliseconds(),
                    getMetrics().getNumberOfActiveTransactions(),
                    getOffsetContext());
        }
    }

    /**
     * Checks whether a heartbeat should be emitted after a mining iteration.
     * <p>
     * This must be called once the iteration's offset bookkeeping is complete so that any heartbeat
     * that is emitted carries the up-to-date offsets, even when no captured row changes were dispatched.
     *
     * @throws InterruptedException if the thread is interrupted
     */
    protected void dispatchHeartbeatEvent() throws InterruptedException {
        getEventDispatcher().dispatchHeartbeatEvent(getPartition(), getOffsetContext());
    }

    /**
     * Execute any steps that should occur before dispatching a data change event.
     *
     * @param event the event, should not be {@code null}
     * @throws InterruptedException if the thread is interrupted
     */
    protected void executeDataChangeEventPreDispatchSteps(LogMinerEventRow event) throws InterruptedException {
        // no-op
    }

    /**
     * Checks whether the DML event can be dispatched.
     *
     * @param event the event, should not be {@code null}
     * @return true if the event can be dispatched, false otherwise
     */
    protected boolean isDispatchAllowedForDataChangeEvent(LogMinerEventRow event) {
        return true;
    }

    /**
     * Checks whether the event has previously been processed.
     *
     * @param event the event, should be {@code null}
     * @return true if the event has previously been processed, false otherwise
     */
    protected boolean hasEventBeenProcessed(LogMinerEventRow event) {
        return false;
    }

    /**
     * Check whether the specified event should be skipped.
     *
     * @param event the event, should not be {@code null}
     * @return true if the event should be skipped, false otherwise
     */
    protected boolean isEventSkipped(LogMinerEventRow event) {
        final RedoThread threadState = currentRedoThreadState.getRedoThread(event.getThread());
        return threadState != null && threadState.isPrivate();
    }

    /**
     * Detects redo thread state transitions between PUBLIC and PRIVATE and logs warnings.
     * Updates {@link #currentRedoThreadState} to the new state.
     *
     * @param newRedoThreadState the new redo thread state, should not be {@code null}
     */
    protected void detectRedoThreadTransitions(RedoThreadState newRedoThreadState) {
        if (currentRedoThreadState != null) {
            for (RedoThread thread : newRedoThreadState.getThreads()) {
                final RedoThread currentThreadInfo = currentRedoThreadState.getRedoThread(thread.getThreadId());
                if (currentThreadInfo != null) {
                    if (currentThreadInfo.isPrivate() && thread.isPublic()) {
                        LOGGER.warn("Redo Thread {} just changed from PRIVATE to PUBLIC, which can lead to unexpected results.", thread.getThreadId());
                    }
                    else if (currentThreadInfo.isPublic() && thread.isPrivate()) {
                        LOGGER.warn("Redo Thread {} just changed from PUBLIC to PRIVATE, which can lead to data loss and unexpected results.", thread.getThreadId());
                    }
                }
            }
        }
        currentRedoThreadState = newRedoThreadState;
    }

    /**
     * Process a specific event.
     *
     * @param event the event, should not be {@code null}
     * @throws SQLException if a database exception occurs
     * @throws InterruptedException if the thread is interrupted
     */
    protected void processEvent(LogMinerEventRow event) throws SQLException, InterruptedException {
        if (!hasEventBeenProcessed(event)) {
            if (!isEventSkipped(event)) {
                preProcessEvent(event);

                switch (event.getEventType()) {
                    case INTERNAL, UNNAMED_OPCODE_118 -> handleInternalEvent(event);
                    case MISSING_SCN -> handleMissingScnEvent(event);
                    case START -> handleStartEvent(event);
                    case COMMIT -> handleCommitEvent(event);
                    case ROLLBACK -> handleRollbackEvent(event);
                    case DDL -> handleSchemaChangeEvent(event);
                    case REPLICATION_MARKER -> handleReplicationMarkerEvent(event);
                    case UNSUPPORTED -> handleUnsupportedEvent(event);
                    case INSERT, UPDATE, DELETE, SELECT_LOB_LOCATOR, LOB_WRITE, LOB_ERASE, XML_BEGIN, XML_WRITE, XML_END,
                            EXTENDED_STRING_BEGIN, EXTENDED_STRING_WRITE ->
                        handleRowEvent(event);
                    case EXTENDED_STRING_END -> handleExtendedStringEndEvent(event);
                    default -> Loggings.logDebugAndTraceRecord(LOGGER, event, "Skipped event {}", event.getEventType());
                }
            }
        }
    }

    /**
     * Resolves a row that carries change data into the events it produces, which are passed to the receiver.
     *
     * @param event the event, should not be {@code null}
     * @param receiver receives the resolved events, should not be {@code null}
     * @throws SQLException if a database exception is thrown
     * @throws InterruptedException if the thread is interrupted
     * @throws DebeziumException if the event is not a row that carries change data
     */
    protected void resolveRowEvent(LogMinerEventRow event, RowEventReceiver receiver) throws SQLException, InterruptedException {
        switch (event.getEventType()) {
            case INSERT, UPDATE, DELETE -> handleDataChangeEvent(event, receiver);
            case SELECT_LOB_LOCATOR -> handleSelectLobLocatorEvent(event, receiver);
            case LOB_WRITE -> handleLobWriteEvent(event, receiver);
            case LOB_ERASE -> handleLobEraseEvent(event, receiver);
            case XML_BEGIN -> handleXmlBeginEvent(event, receiver);
            case XML_WRITE -> handleXmlWriteEvent(event, receiver);
            case XML_END -> handleXmlEndEvent(event, receiver);
            case EXTENDED_STRING_BEGIN -> handleExtendedStringBeginEvent(event, receiver);
            case EXTENDED_STRING_WRITE -> handleExtendedStringWriteEvent(event, receiver);
            default -> throw new DebeziumException("Unexpected row event type " + event.getEventType());
        }
    }

    /**
     * Provides a hook for an implementation to perform common processing behavior for an event
     * before the event is dispatched to its operation-specific handler.
     *
     * @param event the event, should not be {@code null}
     */
    protected void preProcessEvent(LogMinerEventRow event) {
        getBatchMetrics().rowProcessed();
    }

    protected void handleInternalEvent(LogMinerEventRow event) throws InterruptedException {
        // no-op
    }

    /**
     * Handles processing {@code MISSING_SCN} operation events.
     *
     * @param event the event, should not be {@code null}
     */
    protected void handleMissingScnEvent(LogMinerEventRow event) {
        Loggings.logWarningAndTraceRecord(
                LOGGER,
                event,
                "Event with `MISSING_SCN` operation found with SCN {} in transaction {}",
                event.getScn(),
                event.getTransactionId());
    }

    /**
     * Handles processing {@code START} operation events.
     *
     * @param event the event, should not be {@code null}
     * @throws InterruptedException if the thread is interrupted
     */
    protected abstract void handleStartEvent(LogMinerEventRow event) throws InterruptedException;

    /**
     * Handles processing {@code COMMIT} operation events.
     *
     * @param event the event, should not be {@code null}
     * @throws InterruptedException if the thread is interrupted
     */
    protected abstract void handleCommitEvent(LogMinerEventRow event) throws InterruptedException;

    /**
     * Handles processing {@code ROLLBACK} operation events.
     *
     * @param event the event, should not be {@code null}
     * @throws InterruptedException if the thread is interrupted
     */
    protected abstract void handleRollbackEvent(LogMinerEventRow event) throws InterruptedException;

    /**
     * Handles processing {@code DDL} operation events.
     *
     * @param event the event, should not be {@code null}
     * @throws InterruptedException if the thread is interrupted
     */
    protected abstract void handleSchemaChangeEvent(LogMinerEventRow event) throws InterruptedException;

    /**
     * Handles processing {@code REPLICATION_MARKER} operation events.
     *
     * @param event the event, should not be {@code null}
     * @throws InterruptedException if the thread is interrupted
     */
    protected abstract void handleReplicationMarkerEvent(LogMinerEventRow event) throws InterruptedException;

    /**
     * Handles processing {@code UNSUPPORTED} operation events.
     *
     * @param event the event, should not be {@code null}
     */
    protected void handleUnsupportedEvent(LogMinerEventRow event) {
        if (!Strings.isNullOrEmpty(event.getTableName())) {
            Loggings.logWarningAndTraceRecord(LOGGER, event,
                    "An unsupported operation detected for table '{}' in transaction {} with SCN {} on redo thread {}.",
                    event.getTableId(), event.getTransactionId(), event.getScn(), event.getThread());
        }
    }

    /**
     * Handles processing {@code INSERT}, {@code UPDATE}, and {@code DELETE} operation events.
     *
     * @param event the event, should not be {@code null}
     * @param receiver receives the resolved events, should not be {@code null}
     * @throws SQLException if a database exception is thrown
     * @throws InterruptedException if the thread is interrupted
     */
    protected void handleDataChangeEvent(LogMinerEventRow event, RowEventReceiver receiver) throws SQLException, InterruptedException {
        if (!event.isRollbackFlag() && Strings.isNullOrBlank(event.getRedoSql())) {
            LOGGER.trace("Data event in transaction {} with SCN {} has empty redo SQL: {}",
                    event.getTransactionId(), event.getScn(), Loggings.maybeRedactSensitiveData(event));
            return;
        }

        Loggings.logDebugAndTraceRecord(LOGGER, event, "DML: {}", event);

        // LogMiner reports LONG data types with STATUS=2 on UPDATE events, but there is no value
        // in the INFO column, and the record can be managed by the connector successfully. To
        // be backward compatible, only trigger this behavior if there is an error reason when
        // STATUS=2 in the INFO column.
        if (event.hasErrorStatus() && !Strings.isNullOrBlank(event.getInfo())) {
            if (!isDictionaryMismatchTolerated(event) || !isTableKnown(event.getTableId())) {
                // Fail-fast: The SQL_REDO column is not valid and cannot be parsed
                notifyEventProcessingFailure(event, null);
                return;
            }
        }

        // There are some obscure corner cases where Oracle may mistakenly introduce a redo entry provided
        // by LogMiner for temporary tables, which should not happen as they're officially unsupported nor
        // are supported to be tracked by supplemental logging. Should any of these show up in the event
        // stream, they should be gracefully discarded.
        if (isNoSqlRedoForTemporaryTable(event)) {
            Loggings.logDebugAndTraceRecord(LOGGER, event, "Skipped a change for a temporary table.");
            return;
        }

        getBatchMetrics().dataChangeEventObserved(event.getEventType());

        executeDataChangeEventPreDispatchSteps(event);

        final Table table = getTableForDataEvent(event);
        if (table != null) {
            if (isDispatchAllowedForDataChangeEvent(event)) {
                dispatchDataChangeEventInternal(event, table, receiver);
            }
        }
    }

    /**
     * Handles processing {@code SELECT_LOB_LOCATOR} operation events.
     *
     * @param event the event, should not be {@code null}
     * @param receiver receives the resolved events, should not be {@code null}
     * @throws InterruptedException if the thread is interrupted
     */
    protected void handleSelectLobLocatorEvent(LogMinerEventRow event, RowEventReceiver receiver) throws InterruptedException {
        if (getConfig().isLobEnabled()) {
            final TableId tableId = event.getTableId();
            final Table table = getSchema().tableFor(tableId);
            if (table == null) {
                return;
            }

            final LogMinerDmlEntry parsedEvent = selectLobParser.parse(event.getRedoSql(), table);
            parsedEvent.setObjectName(event.getTableName());
            parsedEvent.setObjectOwner(event.getTablespaceName());

            receiver.accept(new SelectLobLocatorEvent(
                    event,
                    parsedEvent,
                    selectLobParser.getColumnName(),
                    selectLobParser.isBinary()));

            getMetrics().incrementTotalChangesCount();
        }
    }

    /**
     * Handles processing {@code LOB_WRITE} operation events.
     *
     * @param event the event, should not be {@code null}
     * @param receiver receives the resolved events, should not be {@code null}
     * @throws InterruptedException if the thread is interrupted
     */
    protected void handleLobWriteEvent(LogMinerEventRow event, RowEventReceiver receiver) throws InterruptedException {
        if (getConfig().isLobEnabled() && !Strings.isNullOrEmpty(event.getRedoSql())) {
            final TableId tableId = event.getTableId();
            final Table table = getSchema().tableFor(tableId);
            if (table == null) {
                return;
            }

            final LobWrite parsedEvent = LobWriteParser.parse(event.getRedoSql());
            if (parsedEvent != null) {
                receiver.accept(new LobWriteEvent(event, parsedEvent));
            }
        }
    }

    /**
     * Handles processing {@code LOB_ERASE} operation events.
     *
     * @param event the event, should not be {@code null}
     * @param receiver receives the resolved events, should not be {@code null}
     * @throws InterruptedException if the thread is interrupted
     */
    protected void handleLobEraseEvent(LogMinerEventRow event, RowEventReceiver receiver) throws InterruptedException {
        if (getConfig().isLobEnabled()) {
            final TableId tableId = event.getTableId();
            final Table table = getSchema().tableFor(tableId);
            if (table != null) {
                receiver.accept(new LobEraseEvent(event));
            }
        }
    }

    /**
     * Handles processing {@code 32K_BEGIN} operation events.
     *
     * @param event the event, should not be {@code null}
     * @param receiver receives the resolved events, should not be {@code null}
     * @throws InterruptedException if the thread is interrupted
     */
    protected void handleExtendedStringBeginEvent(LogMinerEventRow event, RowEventReceiver receiver) throws InterruptedException {
        if (getConfig().isLobEnabled()) {
            final TableId tableId = event.getTableId();
            final Table table = getSchema().tableFor(tableId);
            if (table == null) {
                return;
            }

            final LogMinerDmlEntry parsedEvent = extendedStringParser.parse(event.getRedoSql(), table);
            parsedEvent.setObjectName(event.getTableName());
            parsedEvent.setObjectOwner(event.getTablespaceName());

            receiver.accept(new ExtendedStringBeginEvent(event, parsedEvent, extendedStringParser.getColumnName()));

            getMetrics().incrementTotalChangesCount();
        }
    }

    /**
     * Handles processing {@code 32K_WRITE} operation events.
     *
     * @param event the event, should not be {@code null}
     * @param receiver receives the resolved events, should not be {@code null}
     * @throws InterruptedException if the thread is interrupted
     */
    protected void handleExtendedStringWriteEvent(LogMinerEventRow event, RowEventReceiver receiver) throws InterruptedException {
        if (getConfig().isLobEnabled() && !Strings.isNullOrEmpty(event.getRedoSql())) {
            final TableId tableId = event.getTableId();
            final Table table = getSchema().tableFor(tableId);
            if (table == null) {
                return;
            }

            final String data;
            try {
                data = ExtendedStringWriteParser.parse(event.getRedoSql());
            }
            catch (Exception e) {
                throw new ParsingException(null, "Failed to parse 32K_WRITE event", e);
            }

            receiver.accept(new ExtendedStringWriteEvent(event, data));
        }
    }

    /**
     * Handles processing {@code 32K_END} operation events.
     *
     * @param event the event, should not be {@code null}
     */
    protected void handleExtendedStringEndEvent(LogMinerEventRow event) {
        // no-op
    }

    /**
     * Handles processing {@code XML_BEGIN} operation events.
     *
     * @param event the event, should not be {@code null}
     * @param receiver receives the resolved events, should not be {@code null}
     * @throws InterruptedException if the thread is interrupted
     */
    protected void handleXmlBeginEvent(LogMinerEventRow event, RowEventReceiver receiver) throws InterruptedException {
        if (getConfig().isLobEnabled()) {
            final TableId tableId = event.getTableId();
            final Table table = getSchema().tableFor(tableId);
            if (table == null) {
                return;
            }

            final XmlBeginParser.XmlBegin result = xmlBeginParser.parse(event, table);
            result.parsedEvent().setObjectName(event.getTableName());
            result.parsedEvent().setObjectOwner(event.getTablespaceName());

            receiver.accept(new XmlBeginEvent(event, result.parsedEvent(), result.columnName()));
        }
    }

    /**
     * Handles processing {@code XML_WRITE} operation events.
     *
     * @param event the event, should not be {@code null}
     * @param receiver receives the resolved events, should not be {@code null}
     * @throws InterruptedException if the thread is interrupted
     */
    protected void handleXmlWriteEvent(LogMinerEventRow event, RowEventReceiver receiver) throws InterruptedException {
        if (getConfig().isLobEnabled()) {
            final TableId tableId = event.getTableId();
            final Table table = getSchema().tableFor(tableId);
            if (table != null) {
                final XmlWriteParser.XmlWrite parsedEvent = XmlWriteParser.parse(event, getSchema().getValueConverters().getDatabaseCharacterSet());
                receiver.accept(new XmlWriteEvent(event, parsedEvent.data(), parsedEvent.length()));
            }
        }
    }

    /**
     * Handles processing {@code XML_END} operation events.
     *
     * @param event the event, should not be {@code null}
     * @param receiver receives the resolved events, should not be {@code null}
     * @throws InterruptedException if the thread is interrupted
     */
    protected void handleXmlEndEvent(LogMinerEventRow event, RowEventReceiver receiver) throws InterruptedException {
        if (getConfig().isLobEnabled()) {
            final TableId tableId = event.getTableId();
            final Table table = getSchema().tableFor(tableId);
            if (table != null) {
                receiver.accept(new XmlEndEvent(event));
            }
        }
    }

    /**
     * Waits for the range if it's not completely available in the archive logs yet.
     *
     * @param startScn the range starting SCN number
     * @param endScn the range ending SCN number
     * @return {@code true} if the connector loop should break, {@code false} otherwise
     * @throws SQLException if a database exception occurs
     * @throws InterruptedException if the thread is interrupted
     */
    protected boolean waitForRangeAvailabilityInArchiveLogs(Scn startScn, Scn endScn) throws SQLException, InterruptedException {
        if (endScn.isNull()) {
            // There was no prior iteration yet, sanity check to verify starting SCN
            if (isArchiveLogOnlyModeAndScnIsNotAvailable(startScn)) {
                LOGGER.error("Could not find the start SCN {} in the archive logs, stopping connector.", startScn);
                return true;
            }
        }
        else if (isNoDataProcessedInBatchAndAtEndOfArchiveLogs()) {
            if (endScn.compareTo(getMaximumArchiveLogsScn(startScn)) == 0) {
                // Prior iteration mined up to the last entry in the archive logs and no data was returned.
                return isArchiveLogOnlyModeAndScnIsNotAvailable(endScn.add(Scn.ONE));
            }
            // The endScn + 1 is now available
        }

        // Connector loop should continue to iterate
        return false;
    }

    /**
     * @return {@code true} if no data was processed, and we've reached end of the archive logs, {@code false} otherwise.
     */
    protected abstract boolean isNoDataProcessedInBatchAndAtEndOfArchiveLogs();

    /**
     * Resolves the Oracle LGWR buffer flushing strategy.
     *
     * @return the strategy to be used to flush Oracle's LGWR process, never {@code null}.
     */
    protected LogWriterFlushStrategy resolveFlushStrategy() {
        if (getConfig().isLogMiningReadOnly()) {
            return new ReadOnlyLogWriterFlushStrategy();
        }
        if (getConfig().isRacSystem()) {
            return new RacCommitLogWriterFlushStrategy(getConfig(), getJdbcConfiguration(), getMetrics());
        }
        return new CommitLogWriterFlushStrategy(getConfig(), getStreamingConnection());
    }

    /**
     * Calculates the mining session's upper boundary.
     *
     * @param lowerBoundsScn the current lower boundary
     * @param currentScn the database current write position system change number
     * @return the next iterations maximum upper boundary
     * @throws SQLException if a database exception is thrown
     */
    protected Scn calculateUpperBounds(Scn lowerBoundsScn, Scn currentScn) throws SQLException {
        final Scn maximumScn = getConfig().isArchiveLogOnlyMode() ? getMaximumArchiveLogsScn(lowerBoundsScn) : currentScn;

        Scn result = maximumScn;

        // If the connector is configured with maximum SCN deviation, apply the deviation time.
        // This rolls the current maximum read SCN position back based on the deviation duration.
        final Duration deviation = connectorConfig.getLogMiningMaxScnDeviation();
        if (!deviation.isZero()) {
            Optional<Scn> deviatedScn = calculateDeviatedEndScn(lowerBoundsScn, result, deviation);
            if (deviatedScn.isEmpty()) {
                return Scn.NULL;
            }
            LOGGER.debug("Adjusted upper bounds {} based on deviation to {}.", result, deviatedScn.get());
            result = deviatedScn.get();
        }

        if (CaptureMode.PRIMARY.equals(connectorConfig.getCaptureMode())) {

            // Retrieve the redo thread state and get the minimum flushed SCN across all open redo threads
            Scn minOpenRedoThreadLastScn = streamingConnection.getRedoThreadState()
                    .getThreads()
                    .stream()
                    .filter(RedoThread::isOpen)
                    .map(RedoThread::getLastRedoScn)
                    .min(Scn::compareTo)
                    .orElse(Scn.NULL);

            // If there is a minimum flushed SCN across Open redo threads, and it is before the currently
            // assigned maximum read position, we should attempt to cap the maximum read position based
            // on the redo thread data.
            if (!minOpenRedoThreadLastScn.isNull()) {
                // LogMiner takes the range we provide and subtracts 1 from the start and adds 1 to the upper bounds
                // to create a non-inclusive range from our inclusive range. If we supply the last flushed SCN, the
                // non-inclusive range will specify an SCN beyond what is in the logs, leading to LogMiner failure.
                minOpenRedoThreadLastScn = minOpenRedoThreadLastScn.subtract(
                        Scn.valueOf(connectorConfig.getLogMiningRedoThreadScnAdjustment()));

                if (minOpenRedoThreadLastScn.compareTo(result) < 0) {
                    // There are situations where on first start-up that the startScn may be higher
                    // than the last flushed redo thread SCN, in which case we should delay by one
                    // iteration until the startScn is before the minOpenRedoThreadLastScn
                    if (minOpenRedoThreadLastScn.compareTo(lowerBoundsScn) < 0) {
                        return Scn.NULL;
                    }
                    LOGGER.debug("Adjusting upper bounds {} to minimum read thread flush SCN {}.", result, minOpenRedoThreadLastScn);
                    result = minOpenRedoThreadLastScn;
                }
            }
        }

        if (result.compareTo(lowerBoundsScn) <= 0) {
            // Final sanity check to prevent ORA-01281: SCN range specified is invalid
            LOGGER.debug("Final upper bounds {} matches start read position, delay required.", result);
            return Scn.NULL;
        }

        LOGGER.debug("Final upper bounds range is {}.", result);
        return result;
    }

    /**
     * Checks whether the connector is operating in archive only mode and waits for the specified scn
     * to be available in the logs.
     *
     * @param scn the system change number to check, should never be {@code null}
     * @return {@code true} if archive log only mode and scn is available, {@code false} if connector is
     * not in archive log only mode or the connector is requesting to be shutdown
     * @throws SQLException if a database exception occurs
     * @throws InterruptedException if the thread is interrupted
     */
    protected boolean isArchiveLogOnlyModeAndScnIsNotAvailable(Scn scn) throws SQLException, InterruptedException {
        return connectorConfig.isArchiveLogOnlyMode() && !waitForScnInArchiveLogs(scn);
    }

    /**
     * Pauses the connector's iteration by the configured poll interval.
     *
     * @throws InterruptedException if the thread is interrupted
     */
    protected void pauseBetweenMiningSessions() throws InterruptedException {
        Metronome.sleeper(connectorConfig.getLogMiningPollInterval(), clock).pause();
    }

    /**
     * Prepares the JDBC connection, optionally closing and reconnecting as requested.
     *
     * @param closeAndReconnect specifies whether current connection is closed and reopened
     * @throws SQLException if a database exception occurred
     */
    protected void prepareJdbcConnection(boolean closeAndReconnect) throws SQLException {
        if (closeAndReconnect) {
            // Close and reconnect
            LOGGER.debug("Log switch or maximum session threshold detected, restarting Oracle JDBC connection.");
            streamingConnection.close();

            if (isUsingPluggableDatabase()) {
                // Guarantee on reconnection that the connection resets to the CDB in case the user
                // configured the database.dbname or database.url to point to the PDB
                streamingConnection.resetSessionToCdb();
            }
        }

        // Prepare the session's NLS configuration for streaming
        // This makes sure that specific LogMiner attributes are serialized in a consistent format
        // to minimize the various permutations needed in the value converters.
        setNlsSessionParameters();

        setHashSortArea();

        if (isDroppedTableRecovery()) {
            // Read for each session, the database can be opened with RESETLOGS between two of them
            readIncarnation();
        }
    }

    /**
     * Sets the incarnation in the schema, that of the database together with that of the pluggable database if one is
     * used. If the latter is not known, the incarnation is not known and dropped tables are not recovered.
     */
    private void readIncarnation() throws SQLException {
        String incarnation = streamingConnection.getDatabaseIncarnation();
        Scn startScn = null;
        if (isUsingPluggableDatabase()) {
            final OracleConnection.PdbIncarnation pdbIncarnation = readPdbIncarnation();
            if (pdbIncarnation == null) {
                incarnation = null;
            }
            else {
                incarnation = pdbIncarnation.appendTo(incarnation);
                startScn = pdbIncarnation.startScn();
            }
        }
        getSchema().setDatabaseIncarnation(incarnation, startScn);
        incarnationRead = true;
    }

    /**
     * @return the incarnation of the pluggable database, or {@code null} with a warning, which is not repeated until
     *         the incarnation was read again, if it is not known
     */
    private OracleConnection.PdbIncarnation readPdbIncarnation() {
        OracleConnection.PdbIncarnation incarnation = null;
        Exception failure = null;
        try {
            try {
                incarnation = getLookupConnection().getPdbIncarnation();
            }
            catch (SQLException e) {
                // The session is lost when the pluggable database is closed, so it is read again with a new one
                closeLookupConnection();
                incarnation = getLookupConnection().getPdbIncarnation();
            }
        }
        catch (SQLException | DebeziumException e) {
            closeLookupConnection();
            failure = e;
        }

        if (incarnation == null && !unknownIncarnationLogged) {
            if (failure != null) {
                LOGGER.warn("Cannot read the incarnation of the pluggable database '{}', changes of dropped tables are not recovered.",
                        connectorConfig.getPdbName(), failure);
            }
            else {
                // The view is not accessible (ORA-00942, ORA-01031 or ORA-41900) or has no usable row
                LOGGER.warn("Cannot read the incarnation of the pluggable database '{}', changes of dropped tables are not "
                        + "recovered. The connector user needs SELECT ON V_$PDB_INCARNATION or the SELECT_CATALOG_ROLE role.",
                        connectorConfig.getPdbName());
            }
        }
        unknownIncarnationLogged = incarnation == null;
        return incarnation;
    }

    /**
     * Reads the incarnation again, at most once for a mining session, before an object id is recorded or used. A
     * pluggable database can be flashed back while the mining connection, which is in the root container, stays open.
     */
    private void refreshPdbIncarnation() {
        if (isDroppedTableRecovery() && isUsingPluggableDatabase() && !incarnationRead) {
            try {
                readIncarnation();
            }
            catch (SQLException e) {
                throw new DebeziumException("Failed to read the incarnation of the database", e);
            }
        }
    }

    /**
     * Updates the database time difference in the metrics.
     *
     * @throws SQLException if a database exception occurred
     */
    protected void updateDatabaseTimeDifference() throws SQLException {
        metrics.setDatabaseTimeDifference(streamingConnection.getDatabaseSystemTime());
    }

    /**
     * Get the database's current maximum system change number.
     *
     * @return the database current maximum system change number
     * @throws SQLException if a database exception occurred
     */
    protected Scn getCurrentScn() throws SQLException {
        return streamingConnection.getCurrentScn();
    }

    /**
     * Computes the maximum SCN across all currently known logs.
     *
     * @return the maximum SCN, never {@code null}
     */
    protected Scn getMaximumArchiveLogsScn(Scn startScn) throws SQLException {
        // It is safe to query these in real-time
        final List<LogFile> archiveLogs = logCollector.getLogs(startScn).logFiles()
                .stream().filter(LogFile::isArchive).toList();
        if (archiveLogs.isEmpty()) {
            throw new DebeziumException("Cannot get maximum archive log SCN as no archive logs are present.");
        }

        final Scn maximumScn = archiveLogs.stream().map(LogFile::getNextScn).max(Scn::compareTo).orElseThrow();

        LOGGER.debug("Maximum archive log SCN resolved as {}", maximumScn);
        return maximumScn;
    }

    /**
     * Check whether the mining session should be restarted.
     *
     * @param stopWatch the stop watch tracking the session's lifecycle time
     * @return {@code true} if the mining session has met or exceeded its maximum lifecycle, {@code false} otherwise
     */
    protected boolean isMiningSessionRestartRequired(Stopwatch stopWatch) {
        final Duration maximumSessionDuration = connectorConfig.getLogMiningMaximumSession().orElse(null);
        if (maximumSessionDuration != null) {
            final Duration watchTime = stopWatch.stop().durations().statistics().getTotal();
            if (watchTime.compareTo(maximumSessionDuration) >= 0) {
                LOGGER.info("LogMiner session has exceeded maximum session time of '{}', forcing restart.",
                        maximumSessionDuration);
                return true;
            }

            // Resume the watch
            stopWatch.start();
        }
        return false;
    }

    /**
     * Checks whether a redo log switch has occurred.
     * <p>
     * This method updates the {@link #currentRedoLogSequences} if a log switch has happened, along with
     * the number of log switches in the metrics.
     *
     * @return {@code true} if a log switch has occurred, {@code false} otherwise
     * @throws SQLException if a database exception occurred
     */
    protected boolean checkLogSwitchOccurredAndUpdate() throws SQLException {
        final List<BigInteger> sequences = streamingConnection.queryAndMap(
                SqlUtils.currentRedoLogSequenceQuery(), rs -> {
                    List<BigInteger> results = new ArrayList<>();
                    while (rs.next()) {
                        results.add(new BigInteger(rs.getString(1)));
                    }
                    return results;
                });

        if (!sequences.equals(currentRedoLogSequences)) {
            LOGGER.debug("Current log sequence(s) is now {}, was {}", sequences, currentRedoLogSequences);
            currentRedoLogSequences = sequences;

            metrics.setSwitchCount(streamingConnection.queryAndMap(
                    SqlUtils.switchHistoryQuery(archiveDestinationNames),
                    rs -> rs.next() ? rs.getInt(2) : 0));

            return true;
        }
        return false;
    }

    /**
     * Collects all the log state for the given SCN window and computes the final upper boundary.
     *
     * @param lowerBoundsScn the lower SCN window boundary, should never be {@code null}
     * @param upperBoundsScn the upper SCN window boundary, should never be {@code null}
     * @return the updated mining session upper boundary, never {@code null}
     * @throws SQLException if a database exception occurs
     */
    protected Scn collectLogsAndFinalUpperBoundary(Scn lowerBoundsScn, Scn upperBoundsScn) throws SQLException {
        final LogFilesResult logFilesResult = logCollector.getLogs(lowerBoundsScn);
        currentLogFiles = logFilesResult.logFiles();

        detectRedoThreadTransitions(logFilesResult.redoThreadState());

        SessionLogSelection sessionLogSelection = logFileSessionSelector.selectLogsForSession(logFilesResult, upperBoundsScn);

        sessionLogFilesChanged = !sessionLogSelection.logFiles().equals(sessionLogFiles);
        sessionLogFiles = sessionLogSelection.logFiles();

        if (sessionLogFilesChanged) {
            LOGGER.trace("LogMiner session log files list changed, forcing a new mining session.");
        }

        Scn upperBoundaryScn = sessionLogSelection.effectiveUpperBounds();

        metrics.setRedoLogStatuses(streamingConnection.queryAndMap(
                SqlUtils.redoLogStatusQuery(),
                rs -> {
                    final Map<String, String> results = new LinkedHashMap<>();
                    while (rs.next()) {
                        results.put(rs.getString(1), rs.getString(2));
                    }
                    return results;
                }));

        return upperBoundaryScn;
    }

    /**
     * Applies the current/session log state to the mining session.
     * @throws SQLException if a database exception occurs
     */
    protected void applyLogsToSession() throws SQLException {
        sessionContext.removeAllLogFilesFromSession();

        sessionContext.addLogFiles(sessionLogFiles);

        // These need to be updated when we prepare the session so that log switch check works
        currentRedoLogSequences = currentLogFiles.stream()
                .filter(LogFile::isCurrent)
                .map(LogFile::getSequence)
                .toList();

        metrics.setMinedLogFileNames(sessionLogFiles.stream()
                .map(LogFile::getFileName)
                .collect(Collectors.toSet()));

        metrics.setCurrentLogFileNames(currentLogFiles.stream()
                .filter(LogFile::isCurrent)
                .map(LogFile::getFileName)
                .collect(Collectors.toSet()));

        LOGGER.trace("Mined log filenames: {}", String.join(", ", metrics.getMinedLogFileNames()));
        LOGGER.trace("Current redo log filenames: {}", String.join(", ", metrics.getCurrentLogFileNames()));
    }

    /**
     * Starts a mining session
     *
     * @param startScn starting system change number, may be {@link Scn#NULL} to leave unset
     * @param endScn ending system change number, may be {@link Scn#NULL} to leave unset
     * @param attempts number of attempts at starting the mining session
     * @return {@code true} if the session was started successfully, {@code false} otherwise
     * @throws SQLException if a mining session failed to start
     */
    protected boolean startMiningSession(Scn startScn, Scn endScn, int attempts) throws SQLException {
        try {

            if (connectorConfig.isArchiveLogOnlyMode()) {
                final Scn newEndScn = getMinNextScnAcrossAllThreadMaxNextScnValues();
                if (!newEndScn.equals(endScn)) {
                    LOGGER.debug("Adjusted archive log only mode upper bounds from {} to {}.", endScn, newEndScn);
                    endScn = newEndScn;
                }
            }

            LOGGER.debug("Starting mining session [startScn={}, endScn={}, strategy={}, attempts={}/{}]",
                    startScn, endScn, connectorConfig.getLogMiningStrategy(), attempts, MINING_START_RETRIES);

            incarnationRead = false;
            metrics.setLastMiningSessionRange(startScn, endScn);
            sessionContext.startSession(startScn, endScn, isUsingCommittedDataOnly());
            metrics.setLastMiningSessionStartDuration(sessionContext.getLastSessionStartTime());

            return true;
        }
        catch (Exception e) {
            LogMinerDatabaseStateWriter.writeLogMinerStartParameters(streamingConnection);

            if (e instanceof RetriableLogMinerException) {
                if (attempts <= MINING_START_RETRIES) {
                    LOGGER.warn("Failed to start Oracle LogMiner session, retrying...");
                    return false;
                }

                LOGGER.error("Failed to start Oracle LogMiner after '{}' attempts.", MINING_START_RETRIES, e);
                LogMinerDatabaseStateWriter.writeLogMinerLogFailures(streamingConnection);
            }

            LOGGER.error("Got exception when starting mining session.", e);
            // Capture the database state before throwing the exception up
            LogMinerDatabaseStateWriter.write(streamingConnection);

            throw e;
        }
    }

    /**
     * Ends the current mining session. If the current session does not have an active session, a
     * log message will be recorded and the method acts as a no-op.
     *
     * @throws SQLException if the current mining session cannot be ended gracefully
     */
    protected void endMiningSession() throws SQLException {
        sessionContext.endMiningSession();
    }

    /**
     * Captures the Oracle JDBC session's memory statistics and updates the metrics.
     *
     * @throws SQLException if a database exception occurred
     */
    protected void captureJdbcSessionMemoryStatistics() throws SQLException {
        long sessionUserGlobalAreaMemory = streamingConnection.getSessionStatisticByName("session uga memory");
        long sessionUserGlobalAreaMaxMemory = streamingConnection.getSessionStatisticByName("session uga memory max");
        metrics.setUserGlobalAreaMemory(sessionUserGlobalAreaMemory, sessionUserGlobalAreaMaxMemory);

        long sessionProcessGlobalAreaMemory = streamingConnection.getSessionStatisticByName("session pga memory");
        long sessionProcessGlobalAreaMaxMemory = streamingConnection.getSessionStatisticByName("session pga memory max");
        metrics.setProcessGlobalAreaMemory(sessionProcessGlobalAreaMemory, sessionProcessGlobalAreaMaxMemory);

        if (LOGGER.isDebugEnabled()) {
            final DecimalFormat format = new DecimalFormat("#.##");
            LOGGER.debug("Oracle Session UGA {}MB (max = {}MB), PGA {}MB (max = {}MB)",
                    format.format(sessionUserGlobalAreaMemory / 1024.f / 1024.f),
                    format.format(sessionUserGlobalAreaMaxMemory / 1024.f / 1024.f),
                    format.format(sessionProcessGlobalAreaMemory / 1024.f / 1024.f),
                    format.format(sessionProcessGlobalAreaMaxMemory / 1024.f / 1024.f));
        }
    }

    /**
     * An internal helper method to dispatch schema change events.
     *
     * @param event the event, should not be {@code null}
     * @throws InterruptedException if the thread is interrupted
     */
    protected void dispatchSchemaChangeEventInternal(LogMinerEventRow event) throws InterruptedException {
        final TableId tableId = event.getTableId();

        getOffsetContext().setEventScn(event.getScn()); // todo: check if this breaks unbuffered
        getOffsetContext().setRedoThread(event.getThread());
        getOffsetContext().setRsId(event.getRsId());
        getOffsetContext().setRowId("");
        getOffsetContext().setTransactionSequence(event.getTransactionSequence());

        dispatchSchemaChangeEvent(tableId, event.getObjectId(), event.getRedoSql(), event.getChangeTime(), () -> handleTruncateEvent(event));
    }

    /**
     * Dispatches a schema change event with the current offsets.
     *
     * @param tableId the changed table, should not be {@code null}
     * @param objectId the object identifier of the changed table
     * @param ddl the DDL statement, should not be {@code null}
     * @param changeTime the time of the change, should not be {@code null}
     * @param truncateReceiver called when the DDL statement truncates the table, should not be {@code null}
     * @throws InterruptedException if the thread is interrupted
     */
    protected void dispatchSchemaChangeEvent(TableId tableId, long objectId, String ddl, Instant changeTime,
                                             TruncateReceiver truncateReceiver)
            throws InterruptedException {
        refreshPdbIncarnation();
        getEventDispatcher().dispatchSchemaChangeEvent(
                getPartition(),
                getOffsetContext(),
                tableId,
                new OracleSchemaChangeEventEmitter(
                        getConfig(),
                        getPartition(),
                        getOffsetContext(),
                        tableId,
                        tableId.catalog(),
                        tableId.schema(),
                        objectId,
                        // ALTER TABLE does not populate the data object id, pass object id on purpose
                        objectId,
                        ddl,
                        getSchema(),
                        changeTime,
                        getMetrics(),
                        truncateReceiver));

        if (isDictionaryMismatchPossible() || isDroppedTableRecovery()) {
            // Remove table from the column-based parser cache
            // It will be refreshed on the next DML event that requires special parsing
            reconstructColumnDmlParser.removeTableFromCache(tableId);
        }

        getBatchMetrics().schemaChangeObserved();
    }

    /**
     * An internal helper method to dispatch data change events.
     *
     * @param event the event, should not be {@code null}
     * @param table the event's relational table, should not be {@code null}
     * @param receiver receives the resolved events, should not be {@code null}
     * @throws InterruptedException if the thread is interrupted
     */
    protected void dispatchDataChangeEventInternal(LogMinerEventRow event, Table table, RowEventReceiver receiver) throws InterruptedException {
        final LogMinerDmlEntry parsedEvent = parseDmlStatement(event, table);
        if (parsedEvent != null) {
            parsedEvent.setObjectName(event.getTableName());
            parsedEvent.setObjectOwner(event.getTablespaceName());

            receiver.accept(getConfig().isLogMiningIncludeRedoSql()
                    ? new RedoSqlDmlEvent(event, parsedEvent, event.getRedoSql())
                    : new DmlEvent(event, parsedEvent));

            getMetrics().incrementTotalChangesCount();
        }
    }

    /**
     * Check whether the specific event was included as part of the initial snapshot.
     * <p>
     * This check is necessary when users use specific transaction boundary configurations and the changes pulled
     * from LogMiner go back in time to get all in-progress transactions that existed during the boundary where
     * the initial snapshot was taken. This makes sure we don't reemit an event that we already sent.
     *
     * @param event the event, should not be {@code null}
     * @return true if the event was included in the snapshot, false otherwise
     */
    protected boolean isEventIncludedInSnapshot(LogMinerEventRow event) {
        if (event.getScn().compareTo(getOffsetContext().getSnapshotScn()) < 0) {
            final Map<String, Scn> snapshotPendingTrxs = getOffsetContext().getSnapshotPendingTransactions();
            if (snapshotPendingTrxs == null || !snapshotPendingTrxs.containsKey(event.getTransactionId())) {
                LOGGER.info("Skipping event {} (SCN {}) because it is already included by the initial snapshot",
                        event.getEventType(), event.getScn());
                return true;
            }
        }
        return false;
    }

    /**
     * Checks whether any event that isn't a schema change is skipped.
     * <p>
     * A change of a dropped table may need a lookup in the recycle bin. With the dropped table recovery, the event gets
     * the identifier of the table that it was resolved to.
     *
     * @param event the event, should not be {@code null}
     * @return true if the event should be skipped, false otherwise
     */
    protected boolean isNonSchemaChangeEventSkipped(LogMinerEventRow event) {
        final TableId tableId = event.getTableId();
        if (tableId != null && !EventType.DDL.equals(event.getEventType())) {
            if (isDroppedTableRecovery() && !isDictionaryMismatchPossible() && isObjectIdName(tableId.table())) {
                return isDroppedObjectSkippedWithRecovery(event);
            }
            if (!tableFilter.isIncluded(tableId)) {
                if (isNonIncludedTableSkipped(event)) {
                    LOGGER.debug("Skipping change associated with table '{}' which does not match filters.", tableId);
                    return true;
                }
            }
            else if (isDroppedObjectSkipped(event)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Resolves a change of a dropped table, named {@code OBJ# <id>} (purged) or {@code BIN$...} (recycle bin),
     * with the dropped table recovery, for a strategy that does not tolerate a dictionary mismatch otherwise.
     * <p>
     * The object id of the row names the table if the connector registered the table, either from the snapshot
     * or from the {@code CREATE TABLE} it read from the redo. The change then continues under the name of the
     * table, and is skipped if the filters do not capture it. A captured table with LOB, XML, JSON or extended
     * string columns is not recovered, all its changes are skipped with a warning, because LogMiner cannot read the
     * values of such columns once the table is dropped. The same applies to a table with a {@code ROWID},
     * {@code UROWID}, {@code LONG}, {@code TIMESTAMP WITH TIME ZONE}, {@code TIMESTAMP WITH LOCAL TIME ZONE} or object
     * type column. A change of a partitioned table has the object id of the partition or subpartition, so a table in
     * the recycle bin is also resolved by the object id of the table that the recycle bin reports. A change of a recycle
     * bin table that is still unknown is skipped if the filters do not capture its original name. Anything else is
     * skipped with a warning, because the connector does not know which table it belongs to.
     *
     * @param event the event, should not be {@code null}
     * @return true if the event should be skipped, false otherwise
     */
    private boolean isDroppedObjectSkippedWithRecovery(LogMinerEventRow event) {
        refreshPdbIncarnation();
        final String name = event.getTableId().table();
        long objectId = getDroppedTableObjectId(event.getObjectId(), name);
        TableId resolvedTableId = getSchema().getTableIdByObjectId(objectId, null);
        RecycleBinTable recycleBinTable = null;

        if (resolvedTableId == null && isRecycleBinName(name)) {
            recycleBinTable = getRecycleBinTable(event.getTableId());

            if (recycleBinTable != null && recycleBinTable.objectId() != null && isCapturedTableObjectId(recycleBinTable.objectId())) {
                objectId = recycleBinTable.objectId();
                resolvedTableId = getSchema().getTableIdByObjectId(objectId, null);

                if (!recycleBinTable.partitionedHeap()) {
                    // The rows of an index-organized table are in its index, where the columns are numbered differently
                    logSkippedDroppedTable(event, resolvedTableId, objectId, "it is index-organized or not known to be partitioned");
                    return true;
                }
            }
        }

        if (resolvedTableId == null) {
            if (recycleBinTable != null && !tableFilter.isIncluded(recycleBinTable.originalTableId())) {
                logSkippedRecycleBinTable(event, recycleBinTable);
            }
            else {
                logUnresolvedDroppedObject(event, objectId, recycleBinTable);
            }
            return true;
        }

        event.setTableId(resolvedTableId);

        if (!isCapturedTableObjectId(objectId)) {
            // The object id is still cached, but the table is no longer in the model, not captured or created again
            logUnresolvedDroppedObject(event, objectId, recycleBinTable);
            return true;
        }

        final String reason = getReasonNotRecovered(resolvedTableId, event.getScn());
        if (reason != null) {
            logSkippedDroppedTable(event, resolvedTableId, objectId, reason);
            return true;
        }
        return false;
    }

    /**
     * Get the reason why a change of a captured table cannot be recovered once it is dropped.
     *
     * @param tableId the table, which must be in the schema
     * @param scn the SCN of the change
     * @return the reason for the warning, or {@code null} if the changes can be recovered
     */
    private String getReasonNotRecovered(TableId tableId, Scn scn) {
        if (!isObjectIdOfCurrentIncarnation(getSchema().tableFor(tableId))) {
            return "its object id was not recorded in the current database incarnation, so the change may belong to another table";
        }

        if (!getSchema().isRedoOfCurrentIncarnation(scn)) {
            return "the change is older than the current incarnation of the pluggable database, so it may belong to another table";
        }

        if (!getSchema().getLobColumnsForTable(tableId).isEmpty()) {
            return "it has LOB, XML, JSON or extended string columns";
        }

        // Checked here as well, the snapshot records the column order without the data types
        if (hasColumnOfUnsupportedType(getSchema().tableFor(tableId))) {
            return "it has a column of a data type whose values cannot be "
                    + "read once the table is dropped (ROWID, UROWID, LONG, TIMESTAMP WITH [LOCAL] TIME ZONE or an object type)";
        }

        if (!getSchema().isColumnOrderKnown(tableId)) {
            return "its columns are not known to be numbered as in the "
                    + "connector's model (unused, dropped, invisible, virtual or object type columns, ADD with DEFAULT, "
                    + "or no information was recorded for the table)";
        }
        return null;
    }

    /**
     * Whether a table has a column that is not recovered. All columns are checked, so the result is kept until the
     * table in the schema is replaced, which every change of the table does.
     */
    private boolean hasColumnOfUnsupportedType(Table table) {
        CheckedTable checked = checkedTables.get(table.id());
        if (checked == null || checked.table() != table) {
            checked = new CheckedTable(table, OracleSchemaChangeEventEmitter.hasColumnOfUnsupportedType(table));
            checkedTables.put(table.id(), checked);
        }
        return checked.unsupported();
    }

    private record CheckedTable(Table table, boolean unsupported) {
    }

    /**
     * Logs that a change of a dropped table that the connector does not know is skipped. LogMiner reports only a
     * number for such a change, so it cannot be told apart from a change of a table that is not captured, and it is
     * skipped whatever the event processing failure handling mode is, as it is without the dropped table recovery.
     * A dropped table can leave many rows behind (a single Data Pump export leaves more than a thousand), so each
     * object is warned about only once.
     * <p>
     * Only captured tables are found by object id. A table that is renamed to a captured name is therefore not known
     * until the connector reads the rename, and it is never known if the connector does not follow the statement.
     *
     * @param event the event, should not be {@code null}
     * @param objectId the object id of the dropped table
     * @param recycleBinTable the table in the recycle bin, {@code null} if it is not known
     */
    private void logUnresolvedDroppedObject(LogMinerEventRow event, long objectId, RecycleBinTable recycleBinTable) {
        if (warnedUnresolvedObjectIds.get(objectId) == null) {
            warnedUnresolvedObjectIds.put(objectId, Boolean.TRUE);
            Loggings.logWarningAndTraceRecord(LOGGER, event,
                    "Failed to resolve a table for object id {} in the {} event with SCN {}. The object was dropped before its "
                            + "redo was read and the connector does not know it, so the change is skipped, as without "
                            + "'log.mining.dropped.table.recovery'. If it was a captured table (for example a partitioned one that "
                            + "was purged, or one created by a user in 'internal.log.mining.schema_changes.username.exclude.list'), "
                            + "its changes are not emitted. This also applies to a table that was renamed to a captured name, as long as "
                            + "the connector has not read the rename or if it does not follow the statement. {}After a restart this may "
                            + "refer to changes that were already emitted. Further changes are logged at DEBUG level while the "
                            + "object is not known.",
                    objectId, event.getEventType(), event.getScn(),
                    recycleBinTable == null ? ""
                            : "The table is in the recycle bin with the name '" + recycleBinTable.originalTableId() + "', which matches the filters. ");
        }
        else {
            LOGGER.debug("Skipping {} event of the unresolved object id {} with SCN {}.", event.getEventType(), objectId, event.getScn());
        }
    }

    /**
     * Logs that the changes of a dropped table are not recovered, once for each table.
     *
     * @param event the event, should not be {@code null}
     * @param tableId the resolved table identifier, should not be {@code null}
     * @param objectId the object id of the dropped table
     * @param reason why the changes are not recovered
     */
    private void logSkippedDroppedTable(LogMinerEventRow event, TableId tableId, long objectId, String reason) {
        if (warnedNotRecoveredObjectIds.get(objectId) == null) {
            warnedNotRecoveredObjectIds.put(objectId, Boolean.TRUE);
            Loggings.logWarningAndTraceRecord(LOGGER, event,
                    "Table '{}' (object id {}) was dropped before its redo was read and {}, "
                            + "so its changes are not recovered (first skipped event: {} with SCN {}). After a restart this "
                            + "may refer to changes that were already emitted. Further changes of this table are skipped and logged "
                            + "at DEBUG level.",
                    tableId, objectId, reason, event.getEventType(), event.getScn());
        }
        else {
            LOGGER.debug("Skipping {} event of the dropped table '{}' with SCN {}.", event.getEventType(), tableId, event.getScn());
        }
    }

    /**
     * Get the object id of a change of a dropped table. Oracle 19c reports some rows of a table that was dropped
     * and purged, such as LOB writes, with object id {@code 0}, while the name {@code OBJ# <id>} of the same row
     * still carries the object id of the table. This was observed on Oracle 19.3, it is not documented by Oracle.
     *
     * @param objectId the object id of the row
     * @param tableName the table name of the row, may be {@code null}
     * @return the object id of the row if not {@code 0}, otherwise the id from a {@code OBJ# <id>} name, or {@code 0}
     */
    @VisibleForTesting
    static long getDroppedTableObjectId(long objectId, String tableName) {
        if (objectId != 0 || tableName == null || !tableName.startsWith(OBJECT_ID_NAME_PREFIX)) {
            return objectId;
        }
        try {
            final long nameObjectId = Long.parseLong(tableName.substring(OBJECT_ID_NAME_PREFIX.length()));
            return nameObjectId > 0 ? nameObjectId : objectId;
        }
        catch (NumberFormatException e) {
            return objectId;
        }
    }

    /**
     * Get the object id of the dropped table that a change was resolved to, which is not the one of the row if the
     * row is of a partition.
     */
    private static long getDroppedTableObjectId(LogMinerEventRow event, Table table) {
        final Long objectId = getRecordedObjectId(table);
        return objectId != null ? objectId : getDroppedTableObjectId(event.getObjectId(), event.getTableName());
    }

    /**
     * Check whether a change of a table in the recycle bin is for a table that the connector does not capture.
     * <p>
     * Once a table is dropped, LogMiner no longer reports its changes under the table name but as
     * {@code BIN$...} (the table is in the recycle bin), with a dictionary mismatch status. A filter that accepts
     * everything but an explicit exclusion (an exclude list, a negative lookahead or an include list of a whole
     * schema) accepts that name, so the change would reach the point where a dictionary mismatch stops the
     * connector, even if the table was never captured. The recycle bin keeps the original name of the table,
     * so the filters can be applied to it. The change is skipped only if the filters exclude the original table.
     * In every other case, including a table that is no longer in the recycle bin, nothing changes.
     * <p>
     * The recycle bin has only the last name of the table. A captured table that was renamed to a name that the
     * filters exclude, and then dropped, has changes from the time when it was captured. As long as the connector has
     * not read the rename, its schema has the table with the object id of the change, and the change is not skipped.
     * A change of a partitioned table has the object id of the partition or subpartition, which the schema does not know,
     * so the object id of the table that the recycle bin reports is checked too.
     * <p>
     * Tables that were dropped with {@code PURGE} are reported as {@code OBJ# <id>}, which says nothing about
     * the table, so they are not handled here. Strategies that handle a dictionary mismatch resolve these changes
     * on their own.
     *
     * @param event the event, should not be {@code null}
     * @return true if the event should be skipped, false otherwise
     */
    private boolean isDroppedObjectSkipped(LogMinerEventRow event) {
        if (isDictionaryMismatchPossible() || !isRecycleBinName(event.getTableId().table())) {
            return false;
        }

        if (isCapturedTableObjectId(event.getObjectId())) {
            LOGGER.debug("Not skipping change of '{}' with object id {}, which is the object id of a captured table.",
                    event.getTableId().table(), event.getObjectId());
            return false;
        }

        final RecycleBinTable recycleBinTable = getRecycleBinTable(event.getTableId());
        if (recycleBinTable == null || tableFilter.isIncluded(recycleBinTable.originalTableId())) {
            return false;
        }

        if (recycleBinTable.objectId() != null && isCapturedTableObjectId(recycleBinTable.objectId())) {
            LOGGER.debug("Not skipping change of '{}' with object id {}, it belongs to the captured table with object id {}.",
                    event.getTableId().table(), event.getObjectId(), recycleBinTable.objectId());
            return false;
        }

        logSkippedRecycleBinTable(event, recycleBinTable);
        return true;
    }

    /**
     * Logs that a change is skipped because the filters exclude the original table, with one warning for each table.
     *
     * @param event the event, should not be {@code null}
     * @param recycleBinTable the table in the recycle bin, should not be {@code null}
     */
    private void logSkippedRecycleBinTable(LogMinerEventRow event, RecycleBinTable recycleBinTable) {
        final String name = event.getTableId().table();
        if (warnedRecycleBinNames.get(name) == null) {
            warnedRecycleBinNames.put(name, Boolean.TRUE);
            LOGGER.warn("Skipping changes of table '{}', which is in the recycle bin as '{}' and does not match filters.",
                    recycleBinTable.originalTableId(), name);
        }
        else {
            LOGGER.debug("Skipping change of table '{}' that is in the recycle bin as '{}' and does not match filters.",
                    recycleBinTable.originalTableId(), name);
        }
    }

    /**
     * Check whether an object id is the one of a table that the connector captures.
     * <p>
     * Only a table that is still in the schema with this object id counts. The lookup by object id is cached and can
     * return a table that was renamed or created again since. A table without a recorded object id is not found.
     *
     * @param objectId the object id
     * @return true if a captured table has the object id, false if there is none or it is not known
     */
    private boolean isCapturedTableObjectId(long objectId) {
        final TableId tableId = getSchema().getTableIdByObjectId(objectId, null);
        if (tableId == null || !tableFilter.isIncluded(tableId)) {
            return false;
        }

        final Table table = getSchema().tableFor(tableId);
        return table != null && Objects.equals(getRecordedObjectId(table), objectId);
    }

    /**
     * Whether the object id of a table is recorded in the incarnation of the database that is mined. After the database
     * is opened with {@code RESETLOGS}, the object id of a table that was recorded before can be of another table.
     *
     * @param table the table, should not be {@code null}
     * @return false if the incarnation differs or is not recorded
     */
    private boolean isObjectIdOfCurrentIncarnation(Table table) {
        final Attribute attribute = table.attributeWithName(OracleDatabaseSchema.ATTRIBUTE_OBJECT_ID_INCARNATION);
        return attribute != null && attribute.value() != null
                && attribute.asString().equals(getSchema().getDatabaseIncarnation());
    }

    /**
     * Get the object id that is recorded with a table.
     *
     * @param table the table, should not be {@code null}
     * @return the object id, or {@code null} if it is not known
     */
    private static Long getRecordedObjectId(Table table) {
        final Attribute attribute = table.attributeWithName(OracleDatabaseSchema.ATTRIBUTE_OBJECT_ID);
        return attribute == null || attribute.value() == null ? null : attribute.asLong();
    }

    /**
     * What the recycle bin knows about a dropped table.
     *
     * @param originalTableId the name that the table had when it was dropped
     * @param objectId the object id of the table, {@code null} if it is not known
     * @param partitionedHeap whether the table is partitioned and not index-organized
     */
    @VisibleForTesting
    public record RecycleBinTable(TableId originalTableId, Long objectId, boolean partitionedHeap) {
    }

    /**
     * Get the table of a recycle bin name.
     *
     * @param recycleBinTableId the table id with the recycle bin name, should not be {@code null}
     * @return the table, or {@code null} if the name is not in the recycle bin or cannot be resolved
     */
    private RecycleBinTable getRecycleBinTable(TableId recycleBinTableId) {
        final String name = recycleBinTableId.table();
        final RecycleBinTable cached = recycleBinTables.get(name);
        if (cached != null) {
            return cached;
        }

        final long now = getClock().currentTimeInMillis();
        final Long retryTime = recycleBinRetryTimes.get(name);
        if (retryTime != null) {
            if (now < retryTime) {
                return null;
            }
            recycleBinRetryTimes.remove(name);
        }

        try {
            final RecycleBinTable table = queryRecycleBinTable(recycleBinTableId);
            if (table == null) {
                // not in the recycle bin (any more), ask again later rather than for every row
                recycleBinRetryTimes.put(name, now + RECYCLE_BIN_RETRY_MS);
            }
            else {
                recycleBinTables.put(name, table);
            }
            return table;
        }
        catch (SQLException e) {
            // the warning is logged once for the name until the lookup is repeated
            recycleBinRetryTimes.put(name, now + RECYCLE_BIN_RETRY_MS);
            LOGGER.warn("Cannot find the original table of '{}' in the recycle bin, the lookup is repeated after {} seconds.",
                    recycleBinTableId, RECYCLE_BIN_RETRY_MS / 1000, e);
            closeLookupConnection();
            return null;
        }
    }

    /**
     * Queries the recycle bin for the table of a recycle bin name, with the connection that is also used to reselect
     * LOB values, which is not the connection that is mining.
     * <p>
     * {@code BASE_OBJECT} is the object id of the table, also for a partitioned one. A partitioned table also has rows
     * of the types {@code Table Partition} or {@code Table Composite Partition}, and an index-organized one has a row of
     * a type that starts with {@code IOT}. This was observed on Oracle 19.3 and 23.26, it is not documented by Oracle.
     *
     * @param recycleBinTableId the table id with the recycle bin name, should not be {@code null}
     * @return the table, or {@code null} if the name is not in the recycle bin
     * @throws SQLException if a database exception occurred
     */
    @VisibleForTesting
    protected RecycleBinTable queryRecycleBinTable(TableId recycleBinTableId) throws SQLException {
        return getLookupConnection().prepareQueryAndMap(
                "SELECT t.OWNER, t.ORIGINAL_NAME, t.BASE_OBJECT, "
                        + "(SELECT COUNT(*) FROM DBA_RECYCLEBIN p WHERE p.OBJECT_NAME=t.OBJECT_NAME AND p.OWNER=t.OWNER AND p.TYPE LIKE 'Table%Partition'), "
                        + "(SELECT COUNT(*) FROM DBA_RECYCLEBIN i WHERE i.BASE_OBJECT=t.BASE_OBJECT AND i.TYPE LIKE 'IOT%') "
                        + "FROM DBA_RECYCLEBIN t WHERE t.OBJECT_NAME=? AND t.OWNER=? AND t.TYPE='TABLE'",
                ps -> {
                    ps.setString(1, recycleBinTableId.table());
                    ps.setString(2, recycleBinTableId.schema());
                },
                rs -> {
                    if (!rs.next()) {
                        return null;
                    }
                    final long objectId = rs.getLong(3);
                    return new RecycleBinTable(new TableId(recycleBinTableId.catalog(), rs.getString(1), rs.getString(2)),
                            objectId > 0 ? objectId : null, rs.getInt(4) > 0 && rs.getInt(5) == 0);
                });
    }

    /**
     * Check whether a name is one that Oracle gives to a table in the recycle bin, {@code BIN$<unique id>==$<version>}.
     * Only the version {@code 0} is recognized, any other name is handled as a usual table name.
     */
    private static boolean isRecycleBinName(String tableName) {
        return tableName.startsWith(RECYCLE_BIN_NAME_PREFIX)
                && tableName.endsWith(RECYCLE_BIN_NAME_SUFFIX)
                && tableName.length() == RECYCLE_BIN_NAME_LENGTH;
    }

    /**
     * Checks whether a schema change event is skipped.
     *
     * @param event the event, should not be {@code null}
     * @return true if the event should be skipped, false otherwise
     */
    protected boolean isSchemaChangeEventSkipped(LogMinerEventRow event) {
        final TableId tableId = event.getTableId();
        final boolean skipEvent = getConfig().getLogMiningSchemaChangesUsernameExcludes().stream()
                .anyMatch(name -> name.equalsIgnoreCase(event.getUserName()));

        if (skipEvent) {
            markColumnOrderUnknownBySkippedDdl(event);
            Loggings.logDebugAndTraceRecord(LOGGER, event,
                    "User '{}' is in schema change exclusions, DDL skipped.", event.getUserName());
            return true;
        }
        else if (!Strings.isNullOrEmpty(event.getInfo()) && event.getInfo().startsWith("INTERNAL DDL")) {
            // Internal DDL operations are skipped.
            Loggings.logDebugAndTraceRecord(LOGGER, event, "Internal DDL skipped.");
            return true;
        }
        else if (tableId != null && getSchema().storeOnlyCapturedTables() && !tableFilter.isIncluded(tableId)) {
            Loggings.logDebugAndTraceRecord(LOGGER, event,
                    "Skipped DDL associated with table '{}' because schema history only stores included tables.", tableId);
            return true;
        }

        return tableId == null;
    }

    /**
     * The model does not follow a skipped statement, so the column numbers that LogMiner reports once the table is
     * dropped may not be its column positions anymore.
     */
    private void markColumnOrderUnknownBySkippedDdl(LogMinerEventRow event) {
        if (event.getRedoSql() == null || !OracleSchemaChangeEventEmitter.mayChangeColumns(event.getRedoSql())) {
            return;
        }
        TableId tableId = event.getTableId();
        if ((tableId == null || getSchema().tableFor(tableId) == null) && event.getObjectId() > 0) {
            tableId = getSchema().getTableIdByObjectId(event.getObjectId(), null);
        }
        // Only a table with a recorded order, which the dropped table recovery has set, is changed, and only the one of
        // the statement, which is not a table created again with the same name
        if (tableId != null && getSchema().isColumnOrderKnown(tableId)
                && Objects.equals(getRecordedObjectId(getSchema().tableFor(tableId)), event.getObjectId())) {
            getSchema().recordUnknownColumnOrder(getPartition(), getOffsetContext(), tableId);
        }
    }

    /**
     * Check whether the given table identifier refers to an {@code UNKNOWN} table, which happens
     * when a redo entry's object identifier matches but its version does not match the version
     * in the Oracle data dictionary.
     *
     * @param tableId table identifier, can be {@code null} when the row carries no table name
     * @return true if the table is unknown, false otherwise
     */
    protected boolean isTableKnown(TableId tableId) {
        // A row that carries no table name cannot be resolved any more than an UNKNOWN one can.
        return tableId != null && !tableId.table().equalsIgnoreCase("UNKNOWN");
    }

    /**
     * Parses a DML event, which represents an insert, update, or delete for a given table.
     *
     * @param event the event, should not be {@code null}
     * @param table the table the event is for, should not be {@code null}
     * @return the parsed entry or {@code null} if the parse fails
     */
    protected LogMinerDmlEntry parseDmlStatement(LogMinerEventRow event, Table table) {
        final Instant parseStartTime = Instant.now();
        final boolean droppedObject = isDroppedTableRecovery() && !isDictionaryMismatchPossible() && isObjectIdName(event.getTableName());
        final long droppedObjectId = droppedObject ? getDroppedTableObjectId(event, table) : 0;
        if (droppedObject && unreadableDroppedObjectIds.contains(droppedObjectId)) {
            LOGGER.debug("Skipping {} event of the dropped table '{}' with SCN {}, an earlier change did not match the connector's model.",
                    event.getEventType(), table.id(), event.getScn());
            return null;
        }
        try {
            try {
                final LogMinerDmlParser parser;
                if (event.hasErrorStatus() && !Strings.isNullOrBlank(event.getInfo()) && isDictionaryMismatchTolerated(event)) {
                    parser = reconstructColumnDmlParser;
                }
                else {
                    parser = dmlParser;
                }

                final LogMinerDmlEntry parsedEvent = parser.parse(event.getRedoSql(), table);

                if (parsedEvent.getOldValues().length == 0) {
                    switch (parsedEvent.getEventType()) {
                        case UPDATE, DELETE -> {
                            Loggings.logWarningAndTraceRecord(
                                    LOGGER,
                                    event,
                                    "The DML event in transaction {} at SCN {} contained no before state",
                                    event.getTransactionId(),
                                    event.getScn());
                            getMetrics().incrementWarningCount();
                        }
                    }
                }

                return parsedEvent;
            }
            catch (DmlParserException e) {
                throw new DmlParserException(String.format(
                        "DML statement couldn't be parsed. Please open a Jira issue with the statement '%s'.",
                        event.getRedoSql()),
                        e);
            }
            finally {
                getMetrics().setLastParseTimeDuration(Duration.between(parseStartTime, Instant.now()));
            }
        }
        catch (DmlParserException e) {
            if (droppedObject) {
                // The model does not describe the rows of this table, which would not be read without the recovery
                unreadableDroppedObjectIds.add(droppedObjectId);
                Loggings.logWarningAndTraceRecord(LOGGER, event,
                        "A change of the dropped table '{}' (object id {}) with SCN {} does not match the connector's model, it and "
                                + "further changes of this table are skipped.",
                        table.id(), droppedObjectId, event.getScn(), e);
                return null;
            }
            notifyEventProcessingFailure(event, e);
            return null;
        }
    }

    /**
     * Parse a TRUNCATE event.
     *
     * @param event the event, should not be {@code null}
     * @return the parsed entry, never {@code null}
     */
    protected LogMinerDmlEntry parseTruncateEvent(LogMinerEventRow event) {
        final LogMinerDmlEntry parsedEvent = LogMinerDmlEntryImpl.forValuelessDdl();
        parsedEvent.setObjectName(event.getTableName());
        parsedEvent.setObjectOwner(event.getTablespaceName());

        return parsedEvent;
    }

    /**
     * Handle common notification behavior when an event processing failure occurs.
     *
     * @param event the event, should not be {@code null}
     * @param cause the exception that triggers the notification handler, can be {@code null}
     */
    protected void notifyEventProcessingFailure(LogMinerEventRow event, RuntimeException cause) {
        switch (getConfig().getEventProcessingFailureHandlingMode()) {
            case FAIL -> {
                final String message = String.format(
                        "Oracle LogMiner is unable to re-construct the SQL for '%s' event with SCN %s",
                        event.getEventType(),
                        event.getScn());

                Loggings.logErrorAndTraceRecord(LOGGER, event, message);
                throw (cause != null ? cause : new DebeziumException(message));
            }
            case WARN -> Loggings.logWarningAndTraceRecord(
                    LOGGER,
                    event,
                    "An {} event with SCN {} cannot be parsed. This event will be ignored and skipped.",
                    event.getEventType(),
                    event.getScn());
            default -> Loggings.logDebugAndTraceRecord(
                    LOGGER,
                    event,
                    "An {} event with SCN {} cannot be parsed. This event will be ignored and skipped.",
                    event.getEventType(),
                    event.getScn());
        }
    }

    /**
     * Handle an event whose object cannot be resolved to a table, which leaves the connector unable to
     * decide whether the event belongs to a captured table, let alone emit it.
     *
     * @param event the event, should not be {@code null}
     */
    protected void notifyUnresolvableObjectFailure(LogMinerEventRow event) {
        final String message = String.format(
                "Failed to resolve a table for object id %s in the %s event with SCN %s. Neither LogMiner's data "
                        + "dictionary nor the connector's relational model describe this object, which happens when the "
                        + "table was dropped and purged, or when the data dictionary predates a schema change.",
                event.getObjectId(),
                event.getEventType(),
                event.getScn());

        switch (getConfig().getEventProcessingFailureHandlingMode()) {
            case FAIL -> {
                Loggings.logErrorAndTraceRecord(LOGGER, event, message);
                throw new DebeziumException(message);
            }
            case WARN -> Loggings.logWarningAndTraceRecord(LOGGER, event, message + " This event will be ignored and skipped.");
            default -> Loggings.logDebugAndTraceRecord(LOGGER, event, message + " This event will be ignored and skipped.");
        }
    }

    /**
     * Resolve the relational table for a DML data event.
     *
     * @param event the event, should not be {@code null}
     * @return the resolved relational table, can be {@code null}
     * @throws SQLException if a database exception occurred
     * @throws InterruptedException if the thread is interrupted while dispatching a schema change event
     */
    protected Table getTableForDataEvent(LogMinerEventRow event) throws SQLException, InterruptedException {
        return getTableForDataEvent(getTableIdForDataEvent(event));
    }

    /**
     * Resolves the relational table of a data event by its identifier, fetching an included table that the
     * schema does not know yet.
     *
     * @param tableId the relational table identifier, can be {@code null}
     * @return the relational table, can be {@code null} if the table is not known and not included
     * @throws SQLException if a database exception occurred
     * @throws InterruptedException if the thread is interrupted
     */
    protected Table getTableForDataEvent(TableId tableId) throws SQLException, InterruptedException {
        if (tableId != null) {
            final Table table = getSchema().tableFor(tableId);
            if (table != null) {
                return table;
            }
            if (tableFilter.isIncluded(tableId)) {
                return dispatchSchemaChangeEventAndGetTableForNewConfiguredTable(tableId);
            }
        }
        return null;
    }

    /**
     * Resolves the relational table identifier for a DML data event.
     *
     * @param event the event, should not be {@code null}
     * @return the resolved relational table identifier, can be {@code null}
     * @throws SQLException if a database exception occurred
     */
    protected TableId getTableIdForDataEvent(LogMinerEventRow event) throws SQLException {
        final TableId tableId = event.getTableId();
        if (tableId != null && isDictionaryMismatchPossible()) {
            if (tableId.table().startsWith("BIN$")) {
                // Object was dropped but has not been purged.
                try (OracleConnection connection = new OracleConnection(getConfig(), true)) {
                    return connection.prepareQueryAndMap("SELECT OWNER, ORIGINAL_NAME FROM DBA_RECYCLEBIN WHERE OBJECT_NAME=?",
                            ps -> ps.setString(1, tableId.table()),
                            rs -> {
                                if (rs.next()) {
                                    return new TableId(tableId.catalog(), rs.getString(1), rs.getString(2));
                                }
                                return tableId;
                            });
                }
            }
            else if (!isTableKnown(tableId)) {
                // Object has been dropped and purged, or the data dictionary predates a schema change.
                final TableId resolvedTableId = getSchema().getTableIdByObjectId(event.getObjectId(), event.getDataObjectId());
                if (resolvedTableId != null) {
                    return resolvedTableId;
                }
                notifyUnresolvableObjectFailure(event);
                return null;
            }
        }
        return tableId;
    }

    /**
     * Check whether the event's non-included table should be skipped.
     *
     * @param event the event, should not be {@code null}
     * @return true if the event should be skipped, false otherwise
     */
    protected boolean isNonIncludedTableSkipped(LogMinerEventRow event) {
        if (isDictionaryMismatchPossible()) {
            if (isTableLookupByObjectIdRequired(event)) {
                // Special use case where the table has been dropped and purged, or where the dictionary used
                // for mining predates a schema change, and we are processing an event for that table.
                LOGGER.trace("Found DML for a table that requires an object-id lookup {}.", event.getTableId());

                TableId tableId = getSchema().getTableIdByObjectId(event.getObjectId(), null);
                if (tableId == null && CaptureMode.PHYSICAL_STANDBY.equals(connectorConfig.getCaptureMode())) {
                    tableId = getTableIdByObjectIdFromPrimary(event);
                }

                if (tableId == null) {
                    // The object cannot be named, so the filters cannot decide whether it is captured.
                    // Rather than drop the event silently, defer to the event processing failure mode.
                    notifyUnresolvableObjectFailure(event);
                    return true;
                }
                event.setTableId(tableId);
                return !tableFilter.isIncluded(event.getTableId());
            }
        }
        return true;
    }

    /**
     * Resolves the table identifier for an object that neither the mining dictionary nor the connector's
     * relational model can name by consulting the primary database's catalog.
     * <p>
     * When streaming from a physical standby, the dictionary file can lag behind the redo being mined, so
     * events for tables unknown to the dictionary arrive with object-id based names. The primary's catalog
     * is the only remaining source that can name such an object, which the filters need in order to decide
     * whether the event belongs to a captured table.
     * <p>
     * Answers are cached for the lifetime of the streaming session, including the absence of an answer, so
     * that a busy non-captured table does not cost one round trip to the primary per change. The cache is
     * keyed on the object id and validated against the data object id, so a {@code TRUNCATE} or a table
     * move invalidates an entry. A rename keeps both ids and therefore goes unnoticed until the dictionary
     * file is rebuilt, at which point LogMiner names the table again and this lookup is no longer consulted.
     *
     * @param event the event, should not be {@code null}
     * @return the resolved table identifier carrying the event's catalog, or {@code null} if the object is unknown
     */
    private TableId getTableIdByObjectIdFromPrimary(LogMinerEventRow event) {
        final PrimaryObjectLookup cached = primaryObjectLookups.get(event.getObjectId());
        if (cached != null && cached.dataObjectId() == event.getDataObjectId()) {
            return cached.tableId();
        }

        LOGGER.debug("Querying primary for object={} and data object={}", event.getObjectId(), event.getDataObjectId());
        final OracleConnection primary = connectionFactory.mainConnection();
        if (isUsingPluggableDatabase()) {
            primary.setSessionToPdb(connectorConfig.getPdbName());
        }
        try {
            final TableId tableId = primary.getTableIdByObjectId(event.getTableId().catalog(), event.getObjectId(), event.getDataObjectId());
            primaryObjectLookups.put(event.getObjectId(), new PrimaryObjectLookup(event.getDataObjectId(), tableId));
            return tableId;
        }
        finally {
            if (isUsingPluggableDatabase()) {
                primary.resetSessionToCdb();
            }
        }
    }

    /**
     * A cached answer from the primary's catalog for an object id; a {@code null} table id records that
     * the primary could not name the object either.
     */
    private record PrimaryObjectLookup(long dataObjectId, TableId tableId) {
    }

    /**
     * Check whether an event with the given username should be skipped.
     *
     * @param userName the username, can be {@code null} or {@code empty}
     * @return true to skip, false otherwise
     */
    protected boolean isUserNameSkipped(String userName) {
        if (!Strings.isNullOrEmpty(userName)) {
            final Set<String> userNameExcludes = connectorConfig.getLogMiningUsernameExcludes();
            final Set<String> userNameIncludes = connectorConfig.getLogMiningUsernameIncludes();
            if (userNameExcludes.contains(userName)) {
                LOGGER.debug("Skipped transaction with excluded username {}", userName);
                return true;
            }
            else if (!userNameIncludes.isEmpty() && !userNameIncludes.contains(userName)) {
                LOGGER.debug("Skipped transaction with username {}", userName);
                return true;
            }
        }
        return false;
    }

    /**
     * Check whether an event with the given client identifier should be skipped.
     *
     * @param clientId the client identifier, can be {@code null} or {@code empty}
     * @return true to skip, false otherwise
     */
    protected boolean isClientIdSkipped(String clientId) {
        if (!Strings.isNullOrEmpty(clientId)) {
            final Set<String> clientIdExcludes = connectorConfig.getLogMiningClientIdExcludes();
            final Set<String> clientIdIncludes = connectorConfig.getLogMiningClientIdIncludes();
            if (clientIdExcludes.contains(clientId)) {
                LOGGER.debug("Skipped transaction with excluded client id {}", clientId);
                return true;
            }
            else if (!clientIdIncludes.isEmpty() && !clientIdIncludes.contains(clientId)) {
                LOGGER.debug("Skipped transaction with client id {}", clientId);
                return true;
            }
        }
        return false;
    }

    /**
     * Update common metrics on {@code COMMIT} events.
     *
     * @param event the event, should not be {@code null}
     * @param commitDuration the duration of the commit operation, should not be {@code null}
     * @param eventCount the number of events in the committed transaction
     */
    protected void updateCommitMetrics(LogMinerEventRow event, Duration commitDuration, int eventCount) {
        getMetrics().incrementCommittedTransactionCount();
        getMetrics().setCommitScn(event.getScn());
        getMetrics().setOffsetScn(getOffsetContext().getScn());
        getMetrics().setLastCommitDuration(commitDuration);
        getMetrics().setLastCommitEventCount(eventCount);
    }

    /**
     * Return a list of all active transactions, default returns an empty list.
     */
    protected List<String> getActiveTransactionIds() {
        return Collections.emptyList();
    }

    /**
     * Check whether the event's table represents a dropped table that has been purged or is in the database's
     * object recycle-bin.
     *
     * @param event the event, should not be {@code null}
     * @return true if the table lookup should be done by object identifier, false otherwise
     */
    private boolean isTableLookupByObjectIdRequired(LogMinerEventRow event) {
        return isObjectIdName(event.getTableId().table());
    }

    private boolean isObjectIdName(String tableName) {
        if (tableName == null) {
            return false;
        }
        if (tableName.startsWith(OBJECT_ID_NAME_PREFIX)) {
            // This is a table that has been dropped and purged
            return true;
        }
        else if (isRecycleBinName(tableName)) {
            // This is a table that has been dropped, but not yet purged from the RECYCLEBIN
            return true;
        }
        return false;
    }

    /**
     * Dispatches a schema change event for a newly observed table that matches the filter conditions but
     * does not yet have a relational table in the internal schema topic.
     *
     * @param tableId the table identifier, should not be {@code null}
     * @return the relational table model, may be {@code null}
     * @throws SQLException if a database exception is thrown
     * @throws InterruptedException if the thread is interrupted
     */
    @VisibleForTesting
    protected Table dispatchSchemaChangeEventAndGetTableForNewConfiguredTable(TableId tableId) throws SQLException, InterruptedException {
        LOGGER.warn("Obtaining schema for table {}, which should already be loaded.", tableId);
        // Given that the current connection is used for processing the event data, a separate connection is needed
        try (OracleConnection connection = new OracleConnection(getConfig(), false)) {
            if (isUsingPluggableDatabase()) {
                connection.setSessionToPdb(getConfig().getPdbName());
            }

            getBatchMetrics().tableMetadataQueryObserved();
            final String tableDdl = connection.getTableMetadataDdl(tableId);

            final Long objectId = connection.getTableObjectId(tableId);
            final Long dataObjectId = connection.getTableDataObjectId(tableId);

            final OracleSchemaChangeEventEmitter emitter = new OracleSchemaChangeEventEmitter(
                    getConfig(),
                    getPartition(),
                    getOffsetContext(),
                    tableId,
                    tableId.catalog(),
                    tableId.schema(),
                    objectId,
                    dataObjectId,
                    tableDdl,
                    getSchema(),
                    Instant.now(),
                    getMetrics(),
                    null);
            if (getConfig().isLogMiningDroppedTableRecovery()) {
                emitter.setColumnOrderOfCatalog(connection.isColumnOrderOfSegment(tableId));
            }
            getEventDispatcher().dispatchSchemaChangeEvent(getPartition(), getOffsetContext(), tableId, emitter);

            return getSchema().tableFor(tableId);
        }
        catch (NonRelationalTableException e) {
            LOGGER.warn("{} The event will be skipped.", e.getMessage());
            getMetrics().incrementWarningCount();
            return null;
        }
    }

    /**
     * Sets the NLS parameters for the mining session.
     *
     * @throws SQLException if a database exception occurred
     */
    private void setNlsSessionParameters() throws SQLException {
        // The era suffix is required so that BC values remain distinguishable from AD values in the
        // redo SQL; NLS_DATE_LANGUAGE pins the era markers to "AD"/"BC" regardless of database locale.
        final String NLS_SESSION_PARAMETERS = "ALTER SESSION SET "
                + "  NLS_DATE_FORMAT = 'YYYY-MM-DD HH24:MI:SS AD'"
                + "  NLS_TIMESTAMP_FORMAT = 'YYYY-MM-DD HH24:MI:SS.FF9 AD'"
                + "  NLS_TIMESTAMP_TZ_FORMAT = 'YYYY-MM-DD HH24:MI:SS.FF9 TZH:TZM AD'"
                + "  NLS_NUMERIC_CHARACTERS = '.,'"
                + "  NLS_DATE_LANGUAGE = 'AMERICAN'";
        streamingConnection.executeWithoutCommitting(NLS_SESSION_PARAMETERS);

        // This is necessary so that TIMESTAMP WITH LOCAL TIME ZONE is returned in UTC
        streamingConnection.executeWithoutCommitting("ALTER SESSION SET TIME_ZONE = '00:00'");
    }

    /**
     * Sets the hash/sort area for the mining session.
     *
     * @throws SQLException the hash/sort area
     */
    private void setHashSortArea() throws SQLException {
        final long hashAreaSize = getConfig().getLogMiningHashAreaSize();
        if (hashAreaSize > 0) {
            LOGGER.debug("Setting LogMiner connection HASH_AREA_SIZE={}", hashAreaSize);
            streamingConnection.executeWithoutCommitting("ALTER SESSION SET HASH_AREA_SIZE = " + hashAreaSize);
        }

        final long sortAreaSize = getConfig().getLogMiningSortAreaSize();
        if (sortAreaSize > 0) {
            LOGGER.debug("Setting LogMiner connection SORT_AREA_SIZE={}", sortAreaSize);
            streamingConnection.executeWithoutCommitting("ALTER SESSION SET SORT_AREA_SIZE = " + sortAreaSize);
        }
    }

    /**
     * Checks and validates the database's supplemental logging configuration as well as the lengths of the
     * table and column names that are part of the database schema.
     *
     * @throws SQLException if a database exception occurred
     */
    private void checkDatabaseAndTableState() throws SQLException {
        final Instant start = Instant.now();
        LOGGER.trace("Checking database and table state, this may take time depending on the size of your schema.");
        try {
            if (isUsingPluggableDatabase()) {
                connectionFactory.mainConnection().setSessionToPdb(connectorConfig.getPdbName());
            }

            // Check if ALL supplemental logging is enabled at the database
            if (!isDatabaseAllSupplementalLoggingEnabled()) {
                // Check if MIN supplemental logging is enabled at the database
                if (!isDatabaseMinSupplementalLoggingEnabled()) {
                    throw new DebeziumException("Supplemental logging not properly configured. "
                            + "Use: ALTER DATABASE ADD SUPPLEMENTAL LOG DATA");
                }

                // Check if ALL COLUMNS supplemental logging is enabled for each captured table
                for (TableId tableId : schema.tableIds()) {
                    if (!connectionFactory.mainConnection().isTableExists(tableId)) {
                        LOGGER.warn("Database table '{}' no longer exists, supplemental log check skipped", tableId);
                    }
                    else if (!isTableAllColumnsSupplementalLoggingEnabled(tableId)) {
                        LOGGER.warn("Database table '{}' not configured with supplemental logging \"(ALL) COLUMNS\"; " +
                                "only explicitly changed columns will be captured. " +
                                "Use: ALTER TABLE {}.{} ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS", tableId, tableId.schema(), tableId.table());
                    }
                    final Table table = schema.tableFor(tableId);
                    if (table == null) {
                        // This should never happen; however in the event something would cause it we can
                        // at least get the table identifier thrown in the error to debug from rather
                        // than an erroneous NPE
                        throw new DebeziumException("Unable to find table in relational model: " + tableId);
                    }
                    checkTableColumnNameLengths(table);
                }
            }
            else {
                // ALL supplemental logging is enabled, now check table/column lengths
                for (TableId tableId : schema.tableIds()) {
                    final Table table = schema.tableFor(tableId);
                    if (table == null) {
                        // This should never happen; however in the event something would cause it we can
                        // at least get the table identifier thrown in the error to debug from rather
                        // than an erroneous NPE
                        throw new DebeziumException("Unable to find table in relational model: " + tableId);
                    }
                    checkTableColumnNameLengths(table);
                }
            }
        }
        finally {
            if (isUsingPluggableDatabase()) {
                connectionFactory.mainConnection().resetSessionToCdb();
            }
        }
        LOGGER.trace("Database and table state check finished after {} ms", Duration.between(start, Instant.now()).toMillis());
    }

    /**
     * Returns whether the database is configured with ALL supplemental logging.
     *
     * @return true if all supplemental logging is enabled, false otherwise
     * @throws SQLException if a database exception occurred
     */
    private boolean isDatabaseAllSupplementalLoggingEnabled() throws SQLException {
        return connectionFactory.mainConnection().queryAndMap(SqlUtils.databaseSupplementalLoggingAllCheckQuery(), rs -> {
            while (rs.next()) {
                if ("YES".equalsIgnoreCase(rs.getString(2))) {
                    return true;
                }
            }
            return false;
        });
    }

    /**
     * Returns whether the database is configured with MIN supplemental logging.
     *
     * @return true if min supplemental logging is enabled, false otherwise
     * @throws SQLException if a database exception occurred
     */
    private boolean isDatabaseMinSupplementalLoggingEnabled() throws SQLException {
        return connectionFactory.mainConnection().queryAndMap(SqlUtils.databaseSupplementalLoggingMinCheckQuery(), rs -> {
            while (rs.next()) {
                final String value = rs.getString(2);
                // YES - ADD SUPPLEMENTAL LOG DATA
                // IMPLICIT - ADD SUPPLEMENTAL LOG DATA SUBSET DATABASE REPLICATION (Requires OGG)
                if ("YES".equalsIgnoreCase(value) || "IMPLICIT".equalsIgnoreCase(value)) {
                    return true;
                }
            }
            return false;
        });
    }

    /**
     * Return whether the table is configured with ALL COLUMN supplemental logging.
     *
     * @param tableId table identifier, must not be {@code null}
     * @return true if all column supplemental logging is enabled, false otherwise
     * @throws SQLException if a database exception occurred
     */
    private boolean isTableAllColumnsSupplementalLoggingEnabled(TableId tableId) throws SQLException {
        // A table can be defined with multiple logging groups, hence why this check needs to iterate
        // multiple returned rows to see whether ALL_COLUMN_LOGGING is part of the set.
        return connectionFactory.mainConnection().prepareQueryAndMap(SqlUtils.tableSupplementalLoggingCheckQuery(),
                ps -> {
                    ps.setString(1, tableId.schema());
                    ps.setString(2, tableId.table());
                }, rs -> {
                    while (rs.next()) {
                        if ("ALL COLUMN LOGGING".equals(rs.getString(2))) {
                            return true;
                        }
                    }
                    return false;
                });
    }

    /**
     * Examines the table and column names and logs a warning if any name exceeds {@link #MAXIMUM_NAME_LENGTH}.
     *
     * @param table the table, should not be {@code null}
     */
    private void checkTableColumnNameLengths(Table table) {
        if (table.id().table().length() > MAXIMUM_NAME_LENGTH) {
            LOGGER.warn("Table '{}' won't be captured by Oracle LogMiner because its name exceeds {} characters.",
                    table.id().table(), MAXIMUM_NAME_LENGTH);
        }
        for (Column column : table.columns()) {
            if (column.name().length() > MAXIMUM_NAME_LENGTH) {
                LOGGER.warn("Table '{}' won't be captured by Oracle LogMiner because column '{}' exceeds {} characters.",
                        table.id().table(), column.name(), MAXIMUM_NAME_LENGTH);
            }
        }
    }

    /**
     * Logs the online redo log groups and sizes to the connector logs at streaming startup.
     *
     * @throws SQLException if a database exception occurs
     */
    private void logOnlineRedoLogSizes() throws SQLException {
        connectionFactory.mainConnection().query("SELECT GROUP#, BYTES FROM V$LOG ORDER BY 1", rs -> {
            LOGGER.info("Redo Log Group Sizes:");
            boolean potentiallySmallLogs = false;
            while (rs.next()) {
                long logSize = rs.getLong(2);
                if (logSize < SMALL_REDO_LOG_WARNING) {
                    potentiallySmallLogs = true;
                }
                LOGGER.info("\tGroup #{}: {} bytes", rs.getInt(1), logSize);
            }

            if (isUsingCatalogInRedoStrategy() && potentiallySmallLogs) {
                LOGGER.warn("Redo logs may be sized too small using the default mining strategy, " +
                        "consider increasing redo log sizes to a minimum of 500MB.");
            }
        });
    }

    /**
     * Computes the start SCN for the first mining session.
     * <p>
     * Normally, this would be the snapshot SCN, but if there were pending transactions at the time
     * the snapshot was taken, we'd miss the events in those transactions that have an SCN smaller
     * than the snapshot SCN.
     *
     * @param firstScn the oldest SCN still available in the REDO logs
     * @param offsetScn the SCN from the offsets
     * @param snapshotScn the SCN used to take the snapshot
     */
    private Scn computeStartScnForFirstMiningSession(Scn firstScn, Scn offsetScn, Scn snapshotScn) {
        // This is the initial run of the streaming change event source.
        // We need to compute the correct start offset for mining. That is not the snapshot offset,
        // but the start offset of the oldest transaction that was still pending when the snapshot
        // was taken.
        Map<String, Scn> snapshotPendingTransactions = getOffsetContext().getSnapshotPendingTransactions();
        if (snapshotPendingTransactions == null || snapshotPendingTransactions.isEmpty()) {
            // no pending transactions, we can start mining from the snapshot SCN
            return snapshotScn;
        }
        else {
            // find the oldest transaction we can still fully process, and start from there.
            Scn minScn = snapshotScn;
            for (Map.Entry<String, Scn> entry : snapshotPendingTransactions.entrySet()) {
                String transactionId = entry.getKey();
                Scn scn = entry.getValue();

                LOGGER.info("Transaction {} was pending across snapshot boundary. Start SCN = {}, snapshot SCN = {}",
                        transactionId, scn, offsetScn);

                if (scn.compareTo(firstScn) < 0) {
                    LOGGER.warn("Transaction {} was still ongoing while snapshot was taken, but is no longer completely " +
                            "recorded in the archive logs. Events will be lost. Oldest SCN in logs = {}, TX start SCN = {}",
                            transactionId, firstScn, scn);
                    minScn = firstScn;
                }
                else if (scn.compareTo(minScn) < 0) {
                    minScn = scn;
                }
            }

            // Make sure the commit SCN is at least the snapshot SCN - 1.
            // This ensures we'll never emit events for transactions that were complete before the snapshot was
            // taken.
            if (getOffsetContext().getCommitScn().compareTo(snapshotScn) < 0) {
                LOGGER.info("Setting commit SCN to {} (snapshot SCN - 1) to ensure we don't double-emit events from pre-snapshot transactions.",
                        snapshotScn.subtract(Scn.ONE));
                getOffsetContext().getCommitScn().setCommitScnOnAllThreads(snapshotScn.subtract(Scn.ONE));
            }

            // set start SCN to minScn
            if (minScn.compareTo(offsetScn) <= 0) {
                LOGGER.info("Resetting start SCN from {} (snapshot SCN) to {} (start of oldest complete pending transaction)", offsetScn, minScn);
                return minScn.subtract(Scn.ONE);
            }
        }
        return offsetScn;
    }

    /**
     * Get the first system change number in all available database transaction logs.
     *
     * @return the first system change number, never {@code null}
     * @throws SQLException if no system change number was found
     */
    private Scn getFirstScnAvailableInLogs() throws SQLException {
        return streamingConnection.getFirstScnInLogs(connectorConfig.getArchiveLogRetention(), archiveDestinationNames)
                .orElseThrow(() -> new DebeziumException("Failed to calculate oldest SCN available in logs"));
    }

    /**
     * Waits for the system change number to exist in the archive logs.
     *
     * @param scn the system change number
     * @return {@code true} if the code should continue, {@code false} if the code should end.
     * @throws SQLException if a database exception occurred
     * @throws InterruptedException if the pause between checks is interrupted
     */
    private boolean waitForScnInArchiveLogs(Scn scn) throws SQLException, InterruptedException {
        boolean showMessage = true;
        while (context.isRunning() && !logCollector.isScnInArchiveLogs(scn)) {
            if (showMessage) {
                LOGGER.warn("SCN {} is not yet in archive logs, waiting for log switch.", scn);
                showMessage = false;
            }
            // No batch is being processed while waiting, so pending synchronous signals can safely run here
            dispatcher.processSynchronousSignals();
            Metronome.sleeper(connectorConfig.getArchiveLogOnlyScnPollTime(), getClock()).pause();
        }

        // If the loop broke because the context is no longer running, shutdown is requested
        if (!context.isRunning()) {
            return false;
        }

        if (!showMessage) {
            LOGGER.info("SCN {} is now available in archive logs, log mining session resumed.", scn);
        }

        return true;
    }

    /**
     * Calculates the deviated end scn based on the scn range and deviation.
     *
     * @param lowerboundsScn the mining range's lower bounds
     * @param upperboundsScn the mining range's upper bounds
     * @param deviation the time deviation
     * @return an optional that contains the deviated scn or empty if the operation should be performed again
     */
    private Optional<Scn> calculateDeviatedEndScn(Scn lowerboundsScn, Scn upperboundsScn, Duration deviation) {
        if (connectorConfig.isArchiveLogOnlyMode()) {
            // When archive-only mode is enabled, deviation should be ignored, even when enabled.
            return Optional.of(upperboundsScn);
        }

        final Optional<Scn> calculatedDeviatedEndScn = getDeviatedMaxScn(upperboundsScn, deviation);
        if (calculatedDeviatedEndScn.isEmpty() || calculatedDeviatedEndScn.get().isNull()) {
            // This happens only if the deviation calculation is outside the flashback/undo area or an exception was thrown.
            // In this case we have no choice but to use the upper bounds as a fallback.
            LOGGER.warn("Mining session end SCN deviation calculation is outside undo space, using upperbounds {}. If this continues, " +
                    "consider lowering the value of the '{}' configuration property.", upperboundsScn,
                    OracleConnectorConfig.LOG_MINING_MAX_SCN_DEVIATION_MS.name());
            return Optional.of(upperboundsScn);
        }
        else if (calculatedDeviatedEndScn.get().compareTo(lowerboundsScn) <= 0) {
            // This should also force the outer loop to recall this method again.
            LOGGER.debug("Mining session end SCN deviation as {}, outside of mining range, recalculating.", calculatedDeviatedEndScn.get());
            return Optional.empty();
        }
        else {
            // Calculated SCN is after lower bounds and within flashback/undo area, safe to return.
            return calculatedDeviatedEndScn;
        }
    }

    /**
     * Uses the provided Upperbound SCN and deviation to calculate an SCN that happened in the past at a
     * time based on Oracle's {@code TIMESTAMP_TO_SCN} and {@code SCN_TO_TIMESTAMP} functions.
     *
     * @param upperboundsScn the upper bound system change number, should not be {@code null}
     * @param deviation the time deviation to be applied, should not be {@code null}
     * @return the newly calculated Scn
     */
    private Optional<Scn> getDeviatedMaxScn(Scn upperboundsScn, Duration deviation) {
        try {
            final Scn currentScn = streamingConnection.getCurrentScn();
            final Optional<Instant> currentInstant = streamingConnection.getScnToTimestamp(currentScn);
            final Optional<Instant> upperInstant = streamingConnection.getScnToTimestamp(upperboundsScn);
            if (currentInstant.isPresent() && upperInstant.isPresent()) {
                // If the upper bounds satisfies the deviation time
                if (Duration.between(upperInstant.get(), currentInstant.get()).compareTo(deviation) >= 0) {
                    LOGGER.trace("Upper bounds {} is within deviation period, using it.", upperboundsScn);
                    return Optional.of(upperboundsScn);
                }
            }
            return Optional.of(streamingConnection.getScnAdjustedByTime(upperboundsScn, deviation));
        }
        catch (SQLException e) {
            LOGGER.warn("Failed to calculate deviated max SCN value from {}.", upperboundsScn);
            return Optional.empty();
        }
    }

    private boolean isNoSqlRedoForTemporaryTable(LogMinerEventRow event) {
        return NO_REDO_SQL_FOR_TEMPORARY_TABLES.equals(event.getRedoSql());
    }

    private OracleOffsetContext emptyContext() {
        return OracleOffsetContext.create().logicalName(connectorConfig)
                .snapshotPendingTransactions(Collections.emptyMap())
                .transactionContext(connectorConfig.getTransactionMetadataFactory().getTransactionContext())
                .incrementalSnapshotContext(new SignalBasedIncrementalSnapshotContext<>()).build();
    }

    private Scn getMinNextScnAcrossAllThreadMaxNextScnValues() {
        return getSessionLogFiles().stream()
                .filter(LogFile::isArchive)
                .collect(Collectors.groupingBy(
                        LogFile::getThread,
                        Collectors.mapping(LogFile::getLastScn, Collectors.maxBy(Scn::compareTo))))
                .values()
                .stream()
                .flatMap(Optional::stream)
                .min(Scn::compareTo)
                .orElseThrow(() -> new DebeziumException("Failed to resolve archive logs upper bounds"));
    }

    private LogFileSessionSelector resolveLogFileSessionSelector(OracleConnectorConfig connectorConfig) {
        final int minimumLogCountPerThread = connectorConfig.getLogMiningMinimumLogCount();
        if (minimumLogCountPerThread > 0) {
            switch (connectorConfig.getLogMiningStrategy()) {
                case HYBRID, ONLINE_CATALOG, DICTIONARY_FROM_FILE: {
                    // The maximum checkpoint SCN across redo threads is a lower bound on the upper
                    // boundary of the last mining session before a restart; seeding it restores the
                    // capped window sizing that would otherwise collapse to the minimum log count.
                    final CommitScn commitScn = getOffsetContext().getCommitScn();
                    final Scn minedBoundary = commitScn != null ? commitScn.getMaxCheckpointScn() : Scn.NULL;
                    return new CappedLogFileSessionSelector(
                            minimumLogCountPerThread,
                            connectorConfig.getLogMiningLogCountGrowthMax(),
                            minedBoundary);
                }
            }
        }
        return new UnboundedLogFileSessionSelector();
    }
}
