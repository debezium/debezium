/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.postgresql;

import java.sql.SQLException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.connector.postgresql.connection.PostgresConnection;
import io.debezium.jdbc.JdbcConnection;
import io.debezium.pipeline.EventDispatcher;
import io.debezium.pipeline.notification.NotificationService;
import io.debezium.pipeline.source.snapshot.incremental.DataCollection;
import io.debezium.pipeline.source.snapshot.incremental.SignalBasedIncrementalSnapshotChangeEventSource;
import io.debezium.pipeline.source.spi.DataChangeEventListener;
import io.debezium.pipeline.source.spi.SnapshotProgressListener;
import io.debezium.pipeline.spi.OffsetContext;
import io.debezium.relational.RelationalDatabaseConnectorConfig;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import io.debezium.schema.DatabaseSchema;
import io.debezium.util.Clock;

/**
 * Custom PostgreSQL implementation of the {@link SignalBasedIncrementalSnapshotChangeEventSource} implementation
 * which performs an explicit schema refresh of a table prior to the incremental snapshot starting and optionally
 * acquires a {@code SHARE} lock on the table inside the open-window marker transaction.
 *
 * @author Chris Cranford
 */
public class PostgresSignalBasedIncrementalSnapshotChangeEventSource
        extends SignalBasedIncrementalSnapshotChangeEventSource<PostgresPartition, TableId> {

    private static final Logger LOGGER = LoggerFactory.getLogger(PostgresSignalBasedIncrementalSnapshotChangeEventSource.class);

    private static final String SQL_STATE_INSUFFICIENT_PRIVILEGE = "42501";
    private static final String SQL_STATE_LOCK_NOT_AVAILABLE = "55P03";
    private static final String SQL_STATE_DEADLOCK_DETECTED = "40P01";
    private static final String SQL_STATE_INVALID_TRANSACTION_STATE = "25000";
    private static final long DEADLOCK_RETRY_BACKOFF_MS = 100L;

    private final PostgresConnectorConfig connectorConfig;
    private final PostgresConnection jdbcConnection;
    private final PostgresSchema schema;

    public PostgresSignalBasedIncrementalSnapshotChangeEventSource(RelationalDatabaseConnectorConfig config,
                                                                   JdbcConnection jdbcConnection,
                                                                   EventDispatcher<PostgresPartition, TableId> dispatcher,
                                                                   DatabaseSchema<?> databaseSchema,
                                                                   Clock clock,
                                                                   SnapshotProgressListener<PostgresPartition> progressListener,
                                                                   DataChangeEventListener<PostgresPartition> dataChangeEventListener,
                                                                   NotificationService<PostgresPartition, ? extends OffsetContext> notificationService) {
        super(config, jdbcConnection, dispatcher, databaseSchema, clock, progressListener, dataChangeEventListener, notificationService);
        this.connectorConfig = (PostgresConnectorConfig) config;
        this.jdbcConnection = (PostgresConnection) jdbcConnection;
        this.schema = (PostgresSchema) databaseSchema;
    }

    @Override
    protected boolean requiresRollbackAfterChunkFailure() {
        // PostgreSQL aborts the whole transaction on a failed statement, so every later query on the
        // connection fails until it is rolled back.
        return true;
    }

    @Override
    protected Table refreshTableSchema(Table table) throws SQLException {
        LOGGER.debug("Refreshing table '{}' schema for incremental snapshot.", table.id());
        schema.refreshFromIncrementalSnapshot(jdbcConnection, table.id());
        return schema.tableFor(table.id());
    }

    @Override
    protected void beforeInsertOpenWindow(DataCollection<TableId> dataCollection) throws SQLException {
        if (!connectorConfig.isIncrementalSnapshotLockTableEnabled() || dataCollection == null) {
            return;
        }
        if (jdbcConnection.connection().getAutoCommit()) {
            throw new SQLException(
                    "Cannot acquire SHARE table lock for incremental snapshot open window when auto-commit is enabled",
                    SQL_STATE_INVALID_TRANSACTION_STATE);
        }

        final TableId tableId = dataCollection.getId();
        final long lockTimeoutMs = connectorConfig.getIncrementalSnapshotLockTimeout().toMillis();
        final int maxRetries = connectorConfig.getIncrementalSnapshotLockMaxRetries();

        for (int attempt = 0; attempt <= maxRetries; attempt++) {
            try {
                // SET LOCAL scopes lock_timeout strictly to the open-window transaction so it resets on commit or rollback.
                jdbcConnection.executeWithoutCommitting("SET LOCAL lock_timeout = " + lockTimeoutMs);
                jdbcConnection.executeWithoutCommitting("LOCK TABLE " + tableId.toDoubleQuotedString() + " IN SHARE MODE");
                LOGGER.trace("Acquired SHARE lock on table '{}' with lock_timeout={}ms", tableId, lockTimeoutMs);
                return;
            }
            catch (SQLException e) {
                rollbackQuietly();
                final String sqlState = e.getSQLState();
                if (SQL_STATE_INSUFFICIENT_PRIVILEGE.equals(sqlState)) {
                    LOGGER.error(
                            "Insufficient privileges to acquire SHARE lock on table '{}' for incremental snapshot. "
                                    + "Grant UPDATE, DELETE, TRUNCATE, or MAINTAIN (PostgreSQL 17+), or disable '{}'.",
                            tableId, PostgresConnectorConfig.INCREMENTAL_SNAPSHOT_LOCK_TABLE.name(), e);
                    throw e;
                }
                if (isRetryableLockFailure(sqlState) && attempt < maxRetries) {
                    LOGGER.warn(
                            "Failed to acquire SHARE lock on table '{}' (SQLState={}) on attempt {} of {}; retrying",
                            tableId, sqlState, attempt + 1, maxRetries + 1);
                    if (SQL_STATE_DEADLOCK_DETECTED.equals(sqlState)) {
                        sleepBeforeDeadlockRetry(tableId);
                    }
                    continue;
                }
                throw e;
            }
        }
    }

    @Override
    protected boolean isRetriableWindowOpenFailure(SQLException exception) {
        if (!connectorConfig.isIncrementalSnapshotLockTableEnabled()) {
            return super.isRetriableWindowOpenFailure(exception);
        }
        final String sqlState = exception.getSQLState();
        if (SQL_STATE_INSUFFICIENT_PRIVILEGE.equals(sqlState)
                || SQL_STATE_INVALID_TRANSACTION_STATE.equals(sqlState)
                || isRetryableLockFailure(sqlState)) {
            return false;
        }
        return super.isRetriableWindowOpenFailure(exception);
    }

    private static boolean isRetryableLockFailure(String sqlState) {
        return SQL_STATE_LOCK_NOT_AVAILABLE.equals(sqlState) || SQL_STATE_DEADLOCK_DETECTED.equals(sqlState);
    }

    private void sleepBeforeDeadlockRetry(TableId tableId) throws SQLException {
        try {
            Thread.sleep(DEADLOCK_RETRY_BACKOFF_MS);
        }
        catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new SQLException("Interrupted while retrying SHARE lock for table '" + tableId + "'", interrupted);
        }
    }

    private void rollbackQuietly() {
        try {
            jdbcConnection.rollback();
        }
        catch (SQLException rollbackException) {
            LOGGER.debug("Rollback failed after table lock failure", rollbackException);
        }
    }
}
