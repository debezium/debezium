/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.postgresql;

import static io.debezium.connector.postgresql.PostgresConnectorConfig.LsnFlushTimeoutAction;

import java.sql.SQLException;
import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import org.apache.kafka.connect.errors.ConnectException;
import org.postgresql.core.BaseConnection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.DebeziumException;
import io.debezium.connector.postgresql.connection.LogicalDecodingMessage;
import io.debezium.connector.postgresql.connection.Lsn;
import io.debezium.connector.postgresql.connection.OriginMessage;
import io.debezium.connector.postgresql.connection.PostgresConnection;
import io.debezium.connector.postgresql.connection.ReplicationConnection;
import io.debezium.connector.postgresql.connection.ReplicationMessage;
import io.debezium.connector.postgresql.connection.ReplicationMessage.Operation;
import io.debezium.connector.postgresql.connection.ReplicationStream;
import io.debezium.connector.postgresql.connection.WalPositionLocator;
import io.debezium.heartbeat.DatabaseHeartbeatImpl;
import io.debezium.heartbeat.Heartbeat;
import io.debezium.pipeline.ErrorHandler;
import io.debezium.pipeline.monitor.OffsetActivityMonitor;
import io.debezium.pipeline.monitor.OffsetActivityMonitorService;
import io.debezium.pipeline.source.spi.StreamingChangeEventSource;
import io.debezium.relational.TableId;
import io.debezium.snapshot.SnapshotterService;
import io.debezium.util.Clock;
import io.debezium.util.DelayStrategy;
import io.debezium.util.ElapsedTimeStrategy;
import io.debezium.util.Threads;

/**
 *
 * @author Horia Chiorean (hchiorea@redhat.com), Jiri Pechanec
 */
public class PostgresStreamingChangeEventSource implements StreamingChangeEventSource<PostgresPartition, PostgresOffsetContext> {

    private static final String KEEP_ALIVE_THREAD_NAME = "keep-alive";

    /**
     * Number of received events without sending anything to Kafka which will
     * trigger a "WAL backlog growing" warning.
     */
    private static final int GROWING_WAL_WARNING_LOG_INTERVAL = 10_000;

    private static final Logger LOGGER = LoggerFactory.getLogger(PostgresStreamingChangeEventSource.class);

    // PGOUTPUT decoder sends the messages with larger time gaps than other decoders
    // We thus try to read the message multiple times before we make poll pause
    private static final int THROTTLE_NO_MESSAGE_BEFORE_PAUSE = 5;

    private static final String SQL_STATE_ADMIN_SHUTDOWN = "57P01";

    private final PostgresConnection connection;
    private final PostgresEventDispatcher<TableId> dispatcher;
    private final ErrorHandler errorHandler;
    private final Clock clock;
    private final PostgresSchema schema;
    private final PostgresConnectorConfig connectorConfig;
    private final PostgresTaskContext taskContext;
    private final ReplicationConnection replicationConnection;
    private final AtomicReference<ReplicationStream> replicationStream = new AtomicReference<>();
    private final SnapshotterService snapshotterService;
    private final DelayStrategy pauseNoMessage;
    private final ElapsedTimeStrategy connectionProbeTimer;
    private final ExecutorService lsnFlushExecutor;

    // Offset committing is an asynchronous operation.
    // When connector is restarted we cannot be sure about timing of recovery, offset committing etc.
    // as this is driven by Kafka Connect. This might be a root cause of DBZ-5163.
    // This flag will ensure that LSN is flushed only if we are really in message processing mode.
    private volatile boolean lsnFlushingAllowed = false;

    // Offset commit is executed in a different thread.
    // In case of failure we are going to terminate the processing gracefully from the current thread.
    private volatile boolean commitOffsetFailure = false;

    // Flag to indicate that the connector is closing to prevent new LSN flush operations
    private volatile boolean isClosing = false;

    /**
     * The minimum of (number of event received since the last event sent to Kafka,
     * number of event received since last WAL growing warning issued).
     */
    private long numberOfEventsSinceLastEventSentOrWalGrowingWarning = 0;
    private Lsn lastCompletelyProcessedLsn;
    private PostgresOffsetContext effectiveOffset;
    private final OffsetActivityMonitorService offsetActivityMonitorService;
    private OffsetActivityMonitor<PostgresPartition, PostgresOffsetContext> offsetActivityMonitor;

    private ElapsedTimeStrategy refreshXmin;
    private Long lastXmin;

    private final Duration databaseShutdownDrainTimeout;
    private volatile RecordPosition lastCommittedRecord;
    private RecordPosition lastEmittedRecord;
    private SQLException drainCause;
    private Threads.TimeSince drainElapsed;
    private Thread drainWatchdog;
    private long lastDrainActivityMillis;

    public PostgresStreamingChangeEventSource(PostgresConnectorConfig connectorConfig, SnapshotterService snapshotterService,
                                              PostgresConnection connection, PostgresEventDispatcher<TableId> dispatcher, ErrorHandler errorHandler, Clock clock,
                                              PostgresSchema schema, PostgresTaskContext taskContext, ReplicationConnection replicationConnection) {
        this.connectorConfig = connectorConfig;
        this.connection = connection;
        this.dispatcher = dispatcher;
        this.errorHandler = errorHandler;
        this.clock = clock;
        this.schema = schema;
        pauseNoMessage = DelayStrategy.constant(taskContext.getConfig().getPollInterval());
        this.taskContext = taskContext;
        this.snapshotterService = snapshotterService;
        this.replicationConnection = replicationConnection;
        this.connectionProbeTimer = ElapsedTimeStrategy.constant(Clock.system(), connectorConfig.statusUpdateInterval());
        this.lsnFlushExecutor = Threads.newSingleThreadExecutor(PostgresStreamingChangeEventSource.class, connectorConfig.getLogicalName(), "lsn-flush");
        if (connectorConfig.xminFetchInterval().toMillis() > 0) {
            this.refreshXmin = ElapsedTimeStrategy.constant(Clock.SYSTEM, connectorConfig.xminFetchInterval().toMillis());
        }
        this.offsetActivityMonitorService = OffsetActivityMonitorService.lookup(connectorConfig.getServiceRegistry());
        this.databaseShutdownDrainTimeout = resolveDatabaseShutdownDrainTimeout(connectorConfig);
    }

    private static Duration resolveDatabaseShutdownDrainTimeout(PostgresConnectorConfig connectorConfig) {
        final Duration timeout = connectorConfig.databaseShutdownDrainTimeout();
        if (!timeout.isZero() && !connectorConfig.isFlushLsnOnSource()) {
            LOGGER.warn("Ignoring '{}' because '{}' is '{}'; the connector does not confirm LSNs to the server in this mode",
                    PostgresConnectorConfig.DATABASE_SHUTDOWN_DRAIN_TIMEOUT_MS.name(), PostgresConnectorConfig.LSN_FLUSH_MODE.name(),
                    connectorConfig.getLsnFlushMode().getValue());
            return Duration.ZERO;
        }
        if (!timeout.isZero() && timeout.compareTo(connectorConfig.statusUpdateInterval()) <= 0) {
            LOGGER.warn("'{}' ({} ms) is not greater than '{}' ({} ms); the drain can end only by timeout, so it does not confirm the last processed commit LSN",
                    PostgresConnectorConfig.DATABASE_SHUTDOWN_DRAIN_TIMEOUT_MS.name(), timeout.toMillis(),
                    PostgresConnectorConfig.STATUS_UPDATE_INTERVAL_MS.name(), connectorConfig.statusUpdateInterval().toMillis());
        }
        return timeout;
    }

    private boolean isDatabaseShutdownDrainEnabled() {
        return !databaseShutdownDrainTimeout.isZero();
    }

    private boolean isDrainTimedOut() {
        return drainElapsed.elapsedTime() >= databaseShutdownDrainTimeout.toMillis();
    }

    /**
     * Preserves the original retriable shutdown error once the drain deadline has expired.
     * Failures before the deadline keep their normal classification.
     */
    private Throwable drainFailure(Throwable failure) {
        if (drainCause == null || !isDrainTimedOut()) {
            return failure;
        }
        LOGGER.warn("The replication stream drain did not complete within {} ms; stopping streaming", databaseShutdownDrainTimeout.toMillis());
        if (failure != drainCause) {
            drainCause.addSuppressed(failure);
        }
        return drainCause;
    }

    private void stopDrainWatchdog() {
        if (drainWatchdog != null) {
            stopWatchdog(drainWatchdog, this::isDrainTimedOut);
            drainWatchdog = null;
        }
    }

    /**
     * Stops the watchdog and waits until it has terminated, so that it cannot interrupt the calling thread afterwards.
     * Clears the interrupt status after a drain timeout so that cleanup can close the connections.
     * Interrupts before the drain deadline are preserved.
     */
    static void stopWatchdog(Thread watchdog, BooleanSupplier drainTimedOut) {
        watchdog.interrupt();
        boolean interrupted = false;
        while (true) {
            try {
                watchdog.join();
                break;
            }
            catch (InterruptedException e) {
                interrupted = true;
            }
        }
        if (drainTimedOut.getAsBoolean()) {
            Thread.interrupted();
        }
        else if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public void init(PostgresOffsetContext offsetContext) {

        this.effectiveOffset = offsetContext == null ? PostgresOffsetContext.initialContext(connectorConfig, connection, clock) : offsetContext;
        // refresh the schema so we have a latest view of the DB tables
        initSchema();
    }

    private void initSchema() {
        try {
            schema.refresh(connection, true);
        }
        catch (SQLException e) {
            throw new DebeziumException("Error while executing initial schema load", e);
        }
    }

    @Override
    public void close() {
        isClosing = true;

        if (lsnFlushExecutor != null && !lsnFlushExecutor.isShutdown()) {
            shutdownLsnFlushExecutorGracefully();
        }

        if (connection != null) {
            connection.close();
        }
    }

    @Override
    public void execute(ChangeEventSourceContext context, PostgresPartition partition, PostgresOffsetContext offsetContext)
            throws InterruptedException {

        lsnFlushingAllowed = false;

        // replication slot could exist at the time of starting Debezium, so we will stream from the position in the slot
        // instead of the last position in the database
        boolean hasStartLsnStoredInContext = offsetContext != null;

        try {
            final WalPositionLocator walPosition;

            if (hasStartLsnStoredInContext) {
                // start streaming from the last recorded position in the offset
                final Lsn lsn = this.effectiveOffset.hasCompletelyProcessedPosition() ? this.effectiveOffset.lastCompletelyProcessedLsn()
                        : this.effectiveOffset.lsn();
                final Operation lastProcessedMessageType = this.effectiveOffset.lastProcessedMessageType();
                LOGGER.info("Retrieved latest position from stored offset '{}'", lsn);
                walPosition = new WalPositionLocator(this.effectiveOffset.lastCommitLsn(), lsn, lastProcessedMessageType,
                        this.effectiveOffset.lsnEventsProcessed());
                replicationStream.compareAndSet(null, replicationConnection.startStreaming(lsn, walPosition));
            }
            else {
                LOGGER.info("No previous LSN found in Kafka, streaming from the latest xlogpos or flushed LSN...");
                walPosition = new WalPositionLocator();
                replicationStream.compareAndSet(null, replicationConnection.startStreaming(walPosition));
            }

            // Start keep alive thread to prevent connection timeout during time-consuming operations the DB side.
            ReplicationStream stream = this.replicationStream.get();
            stream.startKeepAlive(Threads.newSingleThreadExecutor(PostgresConnector.class, connectorConfig.getLogicalName(), KEEP_ALIVE_THREAD_NAME));

            // If we need to do a pre-snapshot streaming catch up, we should allow the snapshot transaction to persist
            // but normally we want to start streaming without any open transactions.
            if (!isInPreSnapshotCatchUpStreaming(this.effectiveOffset)) {
                connection.commit();
            }

            this.lastCompletelyProcessedLsn = replicationStream.get().startLsn();

            if (walPosition.searchingEnabled() && this.effectiveOffset.hasCompletelyProcessedPosition()) {
                searchWalPosition(context, partition, this.effectiveOffset, stream, walPosition);
                try {
                    if (!isInPreSnapshotCatchUpStreaming(this.effectiveOffset)) {
                        connection.commit();
                    }
                }
                catch (Exception e) {
                    LOGGER.info("Commit failed while preparing for reconnect", e);
                }
                walPosition.enableFiltering();
                stream.stopKeepAlive();
                replicationConnection.reconnect();
                replicationStream.set(replicationConnection.startStreaming(walPosition.getLastEventStoredLsn(), walPosition));
                stream = this.replicationStream.get();
                stream.startKeepAlive(Threads.newSingleThreadExecutor(PostgresConnector.class, connectorConfig.getLogicalName(), KEEP_ALIVE_THREAD_NAME));
            }
            processMessages(context, partition, this.effectiveOffset, stream);
        }
        catch (Throwable e) {
            errorHandler.setProducerThrowable(drainFailure(e));
        }
        finally {
            stopDrainWatchdog();
            // Close the replication connection even without a stored offset, so that the walsender can exit.
            cleanUpStreamingOnStop(effectiveOffset);
        }
    }

    private void cleanUpStreamingOnStop(PostgresOffsetContext offsetContext) {
        if (replicationConnection != null) {
            LOGGER.debug("stopping streaming...");
            // stop the keep alive thread, this also shuts down the
            // executor pool
            ReplicationStream stream = replicationStream.get();
            if (stream != null) {
                stream.stopKeepAlive();
            }
            // TODO author=Horia Chiorean date=08/11/2016 description=Ideally we'd close the stream, but it's not reliable atm (see javadoc)
            // replicationStream.close();
            // close the connection - this should also disconnect the current stream even if it's blocking
            if (offsetContext != null) {
                try {
                    if (!isInPreSnapshotCatchUpStreaming(offsetContext)) {
                        connection.commit();
                    }
                }
                catch (Exception e) {
                    LOGGER.debug("Exception while committing the regular connection", e);
                }
                try {
                    replicationConnection.close();
                }
                catch (Exception e) {
                    LOGGER.debug("Exception while closing the connection", e);
                }
            }
            replicationStream.set(null);
        }
    }

    private boolean haveNotReceivedStreamingStoppingLsn(PostgresOffsetContext offsetContext, Lsn lastCompletelyProcessedLsn) {
        return offsetContext.getStreamingStoppingLsn() == null ||
                (lastCompletelyProcessedLsn.compareTo(offsetContext.getStreamingStoppingLsn()) < 0);
    }

    private void processMessages(ChangeEventSourceContext context, PostgresPartition partition, PostgresOffsetContext offsetContext, final ReplicationStream stream)
            throws SQLException, InterruptedException {
        LOGGER.info("Processing messages");
        int noMessageIterations = 0;
        while (context.isRunning()
                && haveNotReceivedStreamingStoppingLsn(offsetContext, lastCompletelyProcessedLsn)
                && !commitOffsetFailure) {
            boolean receivedMessage = stream.readPending(message -> processReplicationMessages(partition, offsetContext, stream, message));

            if (drainCause == null) {
                try {
                    probeConnectionIfNeeded();
                }
                catch (SQLException e) {
                    startDrainOrThrow(e, offsetContext);
                }
            }
            else {
                continueDrainOrThrow(offsetContext, receivedMessage);
            }

            if (receivedMessage) {
                noMessageIterations = 0;
                lsnFlushingAllowed = true;
            }
            else {
                dispatcher.dispatchHeartbeatEventAlsoToIncrementalSnapshot(partition, offsetContext);
                noMessageIterations++;
                if (noMessageIterations >= THROTTLE_NO_MESSAGE_BEFORE_PAUSE) {
                    noMessageIterations = 0;
                    pauseNoMessage.sleepWhen(true);
                }
            }

            offsetActivityMonitorService.pulse(partition, offsetContext);

            if (drainCause == null && !isInPreSnapshotCatchUpStreaming(offsetContext)) {
                // During catch up streaming, the streaming phase needs to hold a transaction open so that
                // the phase can stream event up to a specific lsn and the snapshot that occurs after the catch up
                // streaming will not lose the current view of data. Since we need to hold the transaction open
                // for the snapshot, this block must not commit during catch up streaming.
                connection.commit();
            }

            if (context.isPaused()) {
                LOGGER.info("Streaming will now pause");
                context.streamingPaused();
                context.waitSnapshotCompletion();
                LOGGER.info("Streaming resumed");
            }
        }
    }

    private Long getSlotXmin() throws SQLException {
        // when xmin fetch is set to 0, we don't track it to ignore any performance of querying the
        // slot periodically
        if (connectorConfig.xminFetchInterval().toMillis() <= 0) {
            return null;
        }
        assert (this.refreshXmin != null);

        if (this.refreshXmin.hasElapsed() || lastXmin == null) {
            lastXmin = connection.getSlotXmin(connectorConfig.slotName(), connectorConfig.plugin().getPostgresPluginName());
            if (LOGGER.isDebugEnabled()) {
                LOGGER.debug("Fetched new xmin from slot of {}", lastXmin);
            }
        }
        else {
            if (LOGGER.isTraceEnabled()) {
                LOGGER.trace("reusing xmin value of {}", lastXmin);
            }
        }

        return lastXmin;
    }

    private void processReplicationMessages(PostgresPartition partition, PostgresOffsetContext offsetContext, ReplicationStream stream, ReplicationMessage message)
            throws SQLException, InterruptedException {

        final Lsn lsn = stream.lastReceivedLsn();
        LOGGER.trace("Processing replication message {}", message);
        if (message.isLastEventForLsn()) {
            lastCompletelyProcessedLsn = lsn;
        }

        // Tx BEGIN/END event
        if (message.isTransactionalMessage()) {
            if (message.getOperation() == Operation.BEGIN) {
                offsetContext.clearOrigin();
                offsetContext.beginTransaction(message.getCommitLsn());
            }

            offsetContext.updateWalPosition(lsn, lastCompletelyProcessedLsn, message.getCommitTime(), toLong(message.getTransactionId()),
                    getSlotXmin(),
                    null,
                    message.getOperation());

            if (!connectorConfig.shouldProvideTransactionMetadata()) {
                LOGGER.trace("Received transactional message {}", message);
                // Don't skip on BEGIN message as it would flush LSN for the whole transaction
                // too early
                if (message.getOperation() == Operation.COMMIT) {
                    offsetContext.resetLsnEventsProcessed();
                    commitMessage(partition, offsetContext, lsn);
                    dispatcher.dispatchTransactionCommittedEvent(partition, offsetContext, message.getCommitTime());
                }
                return;
            }

            if (message.getOperation() == Operation.BEGIN) {
                dispatcher.dispatchTransactionStartedEvent(partition, toString(message.getTransactionId()), offsetContext, message.getCommitTime());
            }
            else if (message.getOperation() == Operation.COMMIT) {
                offsetContext.resetLsnEventsProcessed();
                commitMessage(partition, offsetContext, lsn);
                // The END event carries this commit LSN, so the final drain confirmation waits until its source offset is acknowledged
                final boolean emitsTransactionEnd = isDatabaseShutdownDrainEnabled() && offsetContext.getTransactionContext().isTransactionInProgress();
                dispatcher.dispatchTransactionCommittedEvent(partition, offsetContext, message.getCommitTime());
                if (emitsTransactionEnd) {
                    lastEmittedRecord = RecordPosition.of(offsetContext);
                }
            }
            maybeWarnAboutGrowingWalBacklog(true);
        }
        else if (message.getOperation() == Operation.MESSAGE) {
            final LogicalDecodingMessage logicalMessage = (LogicalDecodingMessage) message;
            offsetContext.logicalDecodingMessage(lsn, logicalMessage.isTransactional());
            offsetContext.updateWalPosition(lsn, lastCompletelyProcessedLsn, logicalMessage.getCommitTime(), toLong(logicalMessage.getTransactionId()),
                    getSlotXmin(),
                    logicalMessage.getOperation());

            // non-transactional message that will not be followed by a COMMIT message
            if (!logicalMessage.isTransactional()) {
                offsetContext.resetLsnEventsProcessed();
                commitMessage(partition, offsetContext, lsn);
            }

            dispatcher.dispatchLogicalDecodingMessage(
                    partition,
                    offsetContext,
                    clock.currentTimeAsInstant().toEpochMilli(),
                    logicalMessage);
            if (isDatabaseShutdownDrainEnabled() && connectorConfig.getMessageFilter().isIncluded(logicalMessage.getPrefix())) {
                lastEmittedRecord = RecordPosition.of(offsetContext);
            }

            maybeWarnAboutGrowingWalBacklog(true);
        }
        // ORIGIN message - update origin state in offset context
        else if (message.getOperation() == Operation.ORIGIN) {
            OriginMessage originMessage = (OriginMessage) message;
            offsetContext.updateOrigin(originMessage.getOriginName(), originMessage.getOriginLsn());
            LOGGER.trace("Updated origin information: name={}, lsn={}", originMessage.getOriginName(), originMessage.getOriginLsn());
        }
        // DML event
        else {

            if (message.getOperation() == Operation.NOOP) {
                LOGGER.info("Received a NOOP event. This event is no longer processed, and ignored.");
                return;
            }

            TableId tableId = null;
            if (!message.isSkippedMessage()) {
                tableId = PostgresSchema.parse(message.getTable());
                Objects.requireNonNull(tableId);
            }

            offsetContext.incrementLsnEventsProcessed(lsn);
            offsetContext.updateWalPosition(lsn, lastCompletelyProcessedLsn, message.getCommitTime(), toLong(message.getTransactionId()),
                    getSlotXmin(),
                    tableId,
                    message.getOperation());

            boolean dispatched = dispatcher.dispatchDataChangeEvent(
                    partition,
                    tableId,
                    new PostgresChangeRecordEmitter(
                            partition,
                            offsetContext,
                            clock,
                            connectorConfig,
                            schema,
                            connection,
                            tableId,
                            message));
            if (dispatched && isDatabaseShutdownDrainEnabled()) {
                lastEmittedRecord = RecordPosition.of(offsetContext);
            }

            maybeWarnAboutGrowingWalBacklog(dispatched);
        }
    }

    private void searchWalPosition(ChangeEventSourceContext context, PostgresPartition partition, PostgresOffsetContext offsetContext,
                                   final ReplicationStream stream, final WalPositionLocator walPosition)
            throws SQLException, InterruptedException {
        AtomicReference<Lsn> resumeLsn = new AtomicReference<>();
        int noMessageIterations = 0;
        final var progressTracker = new WalSearchProgressTracker(clock, connectorConfig.getWalSearchWarningInterval());

        LOGGER.info("Searching for WAL resume position");
        while (context.isRunning() && resumeLsn.get() == null) {

            boolean receivedMessage = stream.readPending(message -> {
                final Lsn lsn = stream.lastReceivedLsn();
                progressTracker.lsnReceived(lsn);
                resumeLsn.set(walPosition.resumeFromLsn(lsn, message).orElse(null));
            });

            if (resumeLsn.get() == null && progressTracker.shouldWarn()) {
                final Lsn lastReceivedLsn = progressTracker.lastReceivedLsn();
                final String cause = replicationConnection.isOffsetSlotMismatchDetected()
                        ? "A mismatch between the stored offset and the replication slot was reported at startup, so the search cannot end "
                                + "before new changes are written to the WAL; review the '" + PostgresConnectorConfig.OFFSET_SLOT_MISMATCH_STRATEGY.name()
                                + "' setting."
                        : "No new WAL activity has been received from the server; the search ends once new changes are written to the WAL.";
                LOGGER.warn("The search for the WAL resume position has been running for {} ms and has not received a new LSN from the server for {} ms "
                        + "(last received LSN '{}', {}). {} Consider generating WAL traffic on a quiet database, for example with '{}'.",
                        progressTracker.elapsed().toMillis(), progressTracker.timeWithoutProgress().toMillis(),
                        lastReceivedLsn == null ? "none" : lastReceivedLsn, walPosition, cause,
                        DatabaseHeartbeatImpl.HEARTBEAT_ACTION_QUERY_PROPERTY_NAME);
            }

            else if (resumeLsn.get() == null && progressTracker.shouldLogProgress()) {
                LOGGER.info("Still searching for the WAL resume position after {} ms; latest received LSN is '{}'",
                        progressTracker.elapsed().toMillis(), progressTracker.lastReceivedLsn());
            }

            if (receivedMessage) {
                noMessageIterations = 0;
            }
            else {
                dispatcher.dispatchHeartbeatEvent(partition, offsetContext);
                noMessageIterations++;
                if (noMessageIterations >= THROTTLE_NO_MESSAGE_BEFORE_PAUSE) {
                    noMessageIterations = 0;
                    pauseNoMessage.sleepWhen(true);
                }
            }

            probeConnectionIfNeeded();
        }
        LOGGER.info("WAL resume position '{}' discovered", resumeLsn.get());
    }

    private void probeConnectionIfNeeded() throws SQLException {
        if (connectionProbeTimer.hasElapsed()) {
            connection.prepareQuery("SELECT 1");
            connection.commit();
        }
    }

    private void startDrainOrThrow(SQLException e, PostgresOffsetContext offsetContext) throws SQLException {
        if (!isDatabaseShutdownDrainEnabled()
                || !SQL_STATE_ADMIN_SHUTDOWN.equals(e.getSQLState())
                || isInPreSnapshotCatchUpStreaming(offsetContext)) {
            throw e;
        }
        LOGGER.warn("The database server terminated the connector's regular connection ({}). "
                + "Continuing to read the replication stream for up to {} ms so that delivered changes can be confirmed before the server shuts down.",
                e.getMessage(), databaseShutdownDrainTimeout.toMillis());
        drainCause = e;
        drainElapsed = Threads.timeSince(clock);
        drainElapsed.reset();
        lastDrainActivityMillis = clock.currentTimeInMillis();
        // Dispatching blocks while the queue is full, so the timeout check in the loop might never run.
        // The watchdog interrupts the streaming thread when the timeout expires. Only this thread resets drainElapsed.
        final Thread streamingThread = Thread.currentThread();
        drainWatchdog = Threads.timeout("database-shutdown-drain", databaseShutdownDrainTimeout.toMillis(), TimeUnit.MILLISECONDS,
                100, TimeUnit.MILLISECONDS, drainElapsed::elapsedTime, null, streamingThread::interrupt);
        drainWatchdog.setDaemon(true);
        drainWatchdog.start();
    }

    private void continueDrainOrThrow(PostgresOffsetContext offsetContext, boolean receivedMessage) throws SQLException {
        final long now = clock.currentTimeInMillis();
        if (receivedMessage) {
            lastDrainActivityMillis = now;
        }
        if (isDrainTimedOut()) {
            throw drainCause;
        }
        if (now - lastDrainActivityMillis < connectorConfig.statusUpdateInterval().toMillis()) {
            return;
        }
        final RecordPosition emitted = lastEmittedRecord;
        final RecordPosition committed = lastCommittedRecord;
        if (emitted != null && (committed == null || !committed.isAtOrAfter(emitted))) {
            // The last tracked source offset has not been acknowledged yet.
            return;
        }
        final Lsn commitLsn = offsetContext.lastCommitLsn();
        if (commitLsn != null) {
            // Data records carry the previous transaction's commit LSN, so offset commits stop one transaction short.
            // Confirm the last processed commit through the regular flush path.
            commitOffset(Map.of(), Map.of(PostgresOffsetContext.LAST_COMMIT_LSN_KEY, commitLsn.asLong()));
            LOGGER.info("The replication stream is drained; confirming commit LSN '{}' to the server", commitLsn);
        }
        throw drainCause;
    }

    private void commitMessage(PostgresPartition partition, PostgresOffsetContext offsetContext, final Lsn lsn) throws SQLException, InterruptedException {
        lastCompletelyProcessedLsn = lsn;
        offsetContext.updateCommitPosition(lsn, lastCompletelyProcessedLsn);
        maybeWarnAboutGrowingWalBacklog(false);
        dispatcher.dispatchHeartbeatEvent(partition, offsetContext);
    }

    /**
     * If we receive change events but all of them get filtered out, we cannot
     * commit any new offset with Apache Kafka. This in turn means no LSN is ever
     * acknowledged with the replication slot, causing any ever growing WAL backlog.
     * <p>
     * This situation typically occurs if there are changes on the database server,
     * (e.g. in an excluded database), but none of them is in table.include.list.
     * To prevent this, heartbeats can be used, as they will allow us to commit
     * offsets also when not propagating any "real" change event.
     * <p>
     * The purpose of this method is to detect this situation and log a warning
     * every {@link #GROWING_WAL_WARNING_LOG_INTERVAL} filtered events.
     *
     * @param dispatched
     *            Whether an event was sent to the broker or not
     */
    private void maybeWarnAboutGrowingWalBacklog(boolean dispatched) {
        if (dispatched) {
            numberOfEventsSinceLastEventSentOrWalGrowingWarning = 0;
        }
        else {
            numberOfEventsSinceLastEventSentOrWalGrowingWarning++;
        }

        if (numberOfEventsSinceLastEventSentOrWalGrowingWarning > GROWING_WAL_WARNING_LOG_INTERVAL && !dispatcher.heartbeatsEnabled()) {
            LOGGER.warn("Received {} events which were all filtered out, so no offset could be committed. "
                    + "This prevents the replication slot from acknowledging the processed WAL offsets, "
                    + "causing a growing backlog of non-removeable WAL segments on the database server. "
                    + "Consider to either adjust your filter configuration or enable heartbeat events "
                    + "(via the {} option) to avoid this situation.",
                    numberOfEventsSinceLastEventSentOrWalGrowingWarning, Heartbeat.HEARTBEAT_INTERVAL_PROPERTY_NAME);

            numberOfEventsSinceLastEventSentOrWalGrowingWarning = 0;
        }
    }

    @Override
    public void commitOffset(Map<String, ?> partition, Map<String, ?> offset) {
        ReplicationStream replicationStream = this.replicationStream.get();
        final Lsn commitLsn = Lsn.valueOf((Long) offset.get(PostgresOffsetContext.LAST_COMMIT_LSN_KEY));
        final Lsn changeLsn = Lsn.valueOf((Long) offset.get(PostgresOffsetContext.LAST_COMPLETELY_PROCESSED_LSN_KEY));
        final Lsn lsn = (commitLsn != null) ? commitLsn : changeLsn;
        if (isDatabaseShutdownDrainEnabled()) {
            lastCommittedRecord = RecordPosition.of(offset);
        }

        LOGGER.debug("Received offset commit request on commit LSN '{}' and change LSN '{}'", commitLsn, changeLsn);
        if (replicationStream != null && lsn != null) {
            if (!lsnFlushingAllowed) {
                LOGGER.info("Received offset commit request on '{}', but ignoring it. LSN flushing is not allowed yet", lsn);
                return;
            }

            if (LOGGER.isDebugEnabled()) {
                LOGGER.debug("Flushing LSN to server: {}", lsn);
            }
            // tell the server the point up to which we've processed data, so it can be free to recycle WAL segments
            Future<Void> future = null;
            try {
                future = lsnFlushExecutor.submit(() -> {
                    try {
                        replicationStream.flushLsn(lsn);
                        return null;
                    }
                    catch (SQLException e) {
                        commitOffsetFailure = true;
                        cleanUpStreamingOnStop(null);
                        throw new ConnectException(e);
                    }
                });

                future.get(connectorConfig.lsnFlushTimeout().toMillis(), TimeUnit.MILLISECONDS);
            }
            catch (TimeoutException e) {
                future.cancel(true);
                // Handle the timeout according to configuration
                handleTimeout(lsn);
            }
            catch (InterruptedException e) {
                future.cancel(true);
                Thread.currentThread().interrupt();
                LOGGER.warn("LSN flush operation for '{}' was interrupted. Continuing without waiting for flush completion.", lsn);
            }
            catch (ExecutionException e) {
                Throwable cause = e.getCause();
                if (cause instanceof ConnectException) {
                    throw (ConnectException) cause;
                }
                throw new ConnectException("LSN flush operation failed", cause);
            }
            catch (RejectedExecutionException e) {
                if (isClosing) {
                    LOGGER.debug("LSN flush rejected due to connector shutdown, ignoring");
                }
                else {
                    LOGGER.error("LSN flush operation was rejected by executor");
                    throw new ConnectException("LSN flush operation rejected by executor", e);
                }
            }
        }
        else {
            LOGGER.debug("Streaming has already stopped, ignoring commit callback...");
        }
    }

    /**
     * Handles the scenario when an LSN flush timeout occurs.
     *
     * @param lsn the LSN that failed to flush
     */
    private void handleTimeout(Lsn lsn) {
        LsnFlushTimeoutAction action = connectorConfig.lsnFlushTimeoutAction();
        long timeoutMillis = connectorConfig.lsnFlushTimeout().toMillis();
        switch (action) {
            case FAIL:
                LOGGER.error("LSN flush operation for LSN '{}' did not complete within the configured timeout of {} ms. ",
                        lsn, timeoutMillis);
                throw new ConnectException(String.format(
                        "LSN flush operation timed out for LSN '%s'. " +
                                "Task is configured to fail on timeout as configured by lsn.flush.timeout.action configuration.",
                        lsn));
            case WARN:
                LOGGER.warn("LSN flush operation for LSN '{}' did not complete within the configured timeout of {} ms. " +
                        "Continuing to process as configured by lsn.flush.timeout.action configuration.",
                        lsn, timeoutMillis);
                break;
            case IGNORE:
                LOGGER.debug("LSN flush operation for LSN '{}' did not complete within the configured timeout of {} ms. " +
                        "Continuing to process as configured by lsn.flush.timeout.action configuration.",
                        lsn, timeoutMillis);
                break;
        }
    }

    /**
     * Gracefully shuts downs lsnFlushExecutor.
     */
    private void shutdownLsnFlushExecutorGracefully() {
        try {
            lsnFlushExecutor.shutdown();
            long timeoutSeconds = connectorConfig.lsnFlushTimeout().toSeconds();
            if (!lsnFlushExecutor.awaitTermination(timeoutSeconds, TimeUnit.SECONDS)) {
                LOGGER.warn("Lsn flush executor did not terminate gracefully within {} second, forcing shutdown", timeoutSeconds);
                lsnFlushExecutor.shutdownNow();
            }
        }
        catch (InterruptedException e) {
            LOGGER.warn("Interrupted while shutting down lsn flush executor, forcing shutdown");
            lsnFlushExecutor.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public PostgresOffsetContext getOffsetContext() {
        return effectiveOffset;
    }

    @Override
    public Optional<OffsetActivityMonitor<PostgresPartition, PostgresOffsetContext>> getOffsetActivityMonitor() {
        if (offsetActivityMonitor == null) {
            offsetActivityMonitor = new PostgresOffsetActivityMonitor(connectorConfig.getOffsetActivityMonitorInterval());
        }
        return Optional.of(offsetActivityMonitor);
    }

    /**
     * Returns whether the current streaming phase is running a catch up streaming
     * phase that runs before a snapshot. This is useful for transaction
     * management.
     *
     * During pre-snapshot catch up streaming, we open the snapshot transaction
     * early and hold the transaction open throughout the pre snapshot catch up
     * streaming phase so that we know where to stop streaming and can start the
     * snapshot phase at a consistent location. This is opposed the regular streaming,
     * where we do not a lingering open transaction.
     *
     * @return true if the current streaming phase is performing catch up streaming
     */
    private boolean isInPreSnapshotCatchUpStreaming(PostgresOffsetContext offsetContext) {
        return offsetContext.getStreamingStoppingLsn() != null;
    }

    private Long toLong(OptionalLong l) {
        return l.isPresent() ? Long.valueOf(l.getAsLong()) : null;
    }

    private String toString(OptionalLong l) {
        return l.isPresent() ? String.valueOf(l.getAsLong()) : null;
    }

    /**
     * Tracks source offset fields used to gate the drain's final confirmation.
     */
    record RecordPosition(Long commitLsn, Long processedLsn, long eventsProcessed, String messageType) {

        static RecordPosition of(PostgresOffsetContext offsetContext) {
            return new RecordPosition(
                    offsetContext.lastCommitLsn() == null ? null : offsetContext.lastCommitLsn().asLong(),
                    offsetContext.lastCompletelyProcessedLsn() == null ? null : offsetContext.lastCompletelyProcessedLsn().asLong(),
                    offsetContext.lsnEventsProcessed(),
                    offsetContext.lastProcessedMessageType() == null ? null : offsetContext.lastProcessedMessageType().toString());
        }

        static RecordPosition of(Map<String, ?> offset) {
            final Object eventsProcessed = offset.get(PostgresOffsetContext.LSN_EVENTS_PROCESSED_KEY);
            return new RecordPosition(
                    asLong(offset.get(PostgresOffsetContext.LAST_COMMIT_LSN_KEY)),
                    asLong(offset.get(PostgresOffsetContext.LAST_COMPLETELY_PROCESSED_LSN_KEY)),
                    eventsProcessed == null ? 0L : ((Number) eventsProcessed).longValue(),
                    (String) offset.get(SourceInfo.MSG_TYPE_KEY));
        }

        private static Long asLong(Object value) {
            return value == null ? null : ((Number) value).longValue();
        }

        /**
         * Whether this committed position has the same offset fields or belongs to a later transaction.
         */
        boolean isAtOrAfter(RecordPosition emitted) {
            return equals(emitted) || (commitLsn != null && (emitted.commitLsn() == null || Long.compareUnsigned(commitLsn, emitted.commitLsn()) > 0));
        }
    }

    @FunctionalInterface
    public interface PgConnectionSupplier {
        BaseConnection get() throws SQLException;
    }
}
