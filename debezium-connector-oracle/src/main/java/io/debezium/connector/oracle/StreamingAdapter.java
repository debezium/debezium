/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle;

import java.sql.SQLException;
import java.util.Optional;

import io.debezium.config.Configuration;
import io.debezium.connector.base.ChangeEventQueueMetrics;
import io.debezium.connector.oracle.jdbc.OracleConnectionFactory;
import io.debezium.connector.oracle.jdbc.OracleDatabaseSettings;
import io.debezium.pipeline.ErrorHandler;
import io.debezium.pipeline.EventDispatcher;
import io.debezium.pipeline.metrics.CapturedTablesSupplier;
import io.debezium.pipeline.source.spi.EventMetadataProvider;
import io.debezium.pipeline.source.spi.StreamingChangeEventSource;
import io.debezium.pipeline.spi.OffsetContext;
import io.debezium.relational.RelationalSnapshotChangeEventSource.RelationalSnapshotContext;
import io.debezium.relational.TableId;
import io.debezium.relational.history.HistoryRecordComparator;
import io.debezium.snapshot.SnapshotterService;
import io.debezium.util.Clock;

/**
 * Contract that defines unique behavior for each possible {@code connection.adapter}.
 *
 * @author Chris Cranford
 */
public interface StreamingAdapter<T extends AbstractOracleStreamingChangeEventSourceMetrics> {

    /**
     * Controls whether table names are viewed as case-sensitive or not.
     */
    enum TableNameCaseSensitivity {
        /**
         * Sensitive case implies that the table names are taken from the JDBC driver and kept as-is
         * in the in-memory relational objects.  Any {@link TableId} that is obtained will always
         * have a table-name in the case that the driver provided.  This is the default behavior
         * for almost all cases.
         */
        SENSITIVE,

        /**
         * Insensitive case implies that the table names are taken from the JDBC driver and converted
         * to lower-case in the in-memory relational objects.  Any {@link TableId} that is obtained
         * will always have a table-name in lower case regardless of how it may be represented in
         * the database.
         */
        INSENSITIVE
    };

    String getType();

    HistoryRecordComparator getHistoryRecordComparator();

    OffsetContext.Loader<OracleOffsetContext> getOffsetContextLoader();

    StreamingChangeEventSource<OraclePartition, OracleOffsetContext> getSource(OracleConnectionFactory connectionFactory,
                                                                               EventDispatcher<OraclePartition, TableId> dispatcher,
                                                                               ErrorHandler errorHandler, Clock clock,
                                                                               OracleDatabaseSchema schema,
                                                                               OracleTaskContext taskContext,
                                                                               Configuration jdbcConfig,
                                                                               T streamingMetrics, SnapshotterService snapshotterService);

    T getStreamingMetrics(OracleTaskContext taskContext,
                          ChangeEventQueueMetrics changeEventQueueMetrics,
                          EventMetadataProvider metadataProvider,
                          OracleConnectorConfig connectorConfig,
                          CapturedTablesSupplier capturedTablesSupplier);

    /**
     * Returns whether table names are case sensitive.
     *
     * By default the Oracle driver returns table names that are case sensitive.  The table names will
     * be returned in upper-case by default and will only be returned in lower or mixed case when the
     * table is created using double-quotes to preserve case.  The adapter aligns with the driver's
     * behavior and enforces that table names are case sensitive by default.
     *
     * @param connection database connection, should never be {@code null}
     * @return the case sensitivity setting for table names used by the connector's runtime adapter
     */
    default TableNameCaseSensitivity getTableNameCaseSensitivity(OracleConnection connection) {
        return TableNameCaseSensitivity.SENSITIVE;
    }

    /**
     * Returns whether the change event source coordinator sets the streaming {@code Connected} metric.
     *
     * Adapters that need to defer reporting a connected state, e.g. until a connection to a remote
     * process has been established, should return {@code false} and update the metric themselves.
     *
     * @return {@code true} if the coordinator handles the connected metric, {@code false} otherwise
     */
    default boolean isConnectionMetricHandledByCoordinator() {
        return true;
    }

    /**
     * Returns the offset context based on the snapshot state.
     *
     * @param ctx the relational snapshot context, should never be {@code null}
     * @param connectorConfig the connector configuration, should never be {@code null}
     * @param connection the database connection, should never be {@code null}
     * @return the offset context, never {@code null}
     * @throws SQLException if a database error occurred
     */
    OracleOffsetContext determineSnapshotOffset(RelationalSnapshotContext<OraclePartition, OracleOffsetContext> ctx,
                                                OracleConnectorConfig connectorConfig, OracleConnection connection)
            throws SQLException;

    /**
     * Returns the value converter for the streaming adapter.
     *
     * @param connectorConfig the connector configuration, shoudl never be {@code null}
     * @param connection the database connection, should never be {@code null}
     * @param databaseSettings the settings read from the captured database, should never be {@code null}
     * @return the value converter to be used
     */
    default OracleValueConverters getValueConverter(OracleConnectorConfig connectorConfig, OracleConnection connection,
                                                    OracleDatabaseSettings databaseSettings) {
        return new OracleValueConverters(connectorConfig, connection, databaseSettings);
    }

    /**
     * Returns the Scn stored in the offset.
     *
     * @param offsetContext the connector offset context
     *
     * @return the {@code Scn} stored in the offset
     */
    Scn getOffsetScn(OracleOffsetContext offsetContext);

    /**
     * Returns the position of the streaming event that the offset context describes, see
     * {@link OffsetContext#getEventPosition()}. Each adapter builds it from the offset values that it uses to skip the
     * events it already sent when it resumes after a restart.
     *
     * @param offsetContext the offset context of the current streaming event, should never be {@code null}
     * @return the position, or empty if the adapter cannot tell one that stays the same when the event is read again
     */
    default Optional<String> getEventPosition(OracleOffsetContext offsetContext) {
        return Optional.empty();
    }

    /**
     * Creates a copy of the existing offsets.
     *
     * @param connectorConfig the connector configuration, should never be {@code null}
     * @param offsetContext the current offset context, should never be {@code null}
     * @return a copy of the offset context for this adapter
     */
    OracleOffsetContext copyOffset(OracleConnectorConfig connectorConfig, OracleOffsetContext offsetContext);
}
