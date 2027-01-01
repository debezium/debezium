/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.debezium.connector.sqlserver;

import java.io.Reader;
import java.io.StringReader;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.NClob;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Matcher;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.microsoft.sqlserver.jdbc.SQLServerDriver;

import io.debezium.DebeziumException;
import io.debezium.annotation.VisibleForTesting;
import io.debezium.config.CommonConnectorConfig;
import io.debezium.config.Configuration;
import io.debezium.config.Field;
import io.debezium.data.Envelope;
import io.debezium.jdbc.JdbcConfiguration;
import io.debezium.jdbc.JdbcConnection;
import io.debezium.pipeline.spi.OffsetContext;
import io.debezium.pipeline.spi.Partition;
import io.debezium.relational.Column;
import io.debezium.relational.ColumnEditor;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import io.debezium.snapshot.SnapshotterService;

import microsoft.sql.Vector;

/**
 * {@link JdbcConnection} extension to be used with Microsoft SQL Server
 *
 * @author Horia Chiorean (hchiorea@redhat.com), Jiri Pechanec
 *
 */
public class SqlServerConnection extends JdbcConnection {

    public static final String INSTANCE_NAME = "instance";

    private static final String GET_DATABASE_NAME = "SELECT name FROM sys.databases WHERE name = ?";

    private static final Logger LOGGER = LoggerFactory.getLogger(SqlServerConnection.class);

    private static final String STATEMENTS_PLACEHOLDER = "#";
    private static final String DATABASE_NAME_PLACEHOLDER = "#db";
    private static final String TABLE_NAME_PLACEHOLDER = "#table";
    private static final String FUNCTION_NAME_PLACEHOLDER = "#function";
    private static final String PREFIX_CDC_DATA = "[cdc_data].";
    private static final String GET_ALL_CHANGES_FUNCTION_PREFIX = "fn_cdc_get_all_changes_";
    private static final String GET_MAX_LSN = "SELECT #db.sys.fn_cdc_get_max_lsn()";
    private static final String GET_MAX_TRANSACTION_LSN = "SELECT MAX(start_lsn) FROM #db.cdc.lsn_time_mapping WITH (NOLOCK) WHERE tran_id <> 0x00";
    private static final String GET_NTH_TRANSACTION_LSN_FROM_BEGINNING = "SELECT MAX(start_lsn) FROM (SELECT TOP (?) start_lsn FROM #db.cdc.lsn_time_mapping WITH (NOLOCK) WHERE tran_id <> 0x00 ORDER BY start_lsn) as next_lsns";
    private static final String GET_NTH_TRANSACTION_LSN_FROM_LAST = "SELECT MAX(start_lsn) FROM (SELECT TOP (? + 1) start_lsn FROM #db.cdc.lsn_time_mapping WITH (NOLOCK) WHERE start_lsn >= ? AND tran_id <> 0x00 ORDER BY start_lsn) as next_lsns";

    private static final String GET_MIN_LSN = "SELECT #db.sys.fn_cdc_get_min_lsn(?)";
    private static final String LOCK_TABLE = "SELECT * FROM #table WITH (TABLOCKX)";
    private static final String INCREMENT_LSN = "SELECT #db.sys.fn_cdc_increment_lsn(?)";
    private static final String LSN_TIMESTAMP_SELECT_STATEMENT_JOIN = "TODATETIMEOFFSET(ltm.tran_end_time, DATEPART(TZOFFSET, SYSDATETIMEOFFSET()))";
    // fn_cdc_get_all_changes does not return __$command_id; join the change table for it.
    private static final String GET_ALL_CHANGES_FOR_TABLE_SELECT = "SELECT cdc_data.[__$start_lsn], cdc_data.[__$seqval], cdc_data.[__$operation], cdc_data.[__$update_mask], ct.[__$command_id], #, "
            + LSN_TIMESTAMP_SELECT_STATEMENT_JOIN;
    private static final String GET_ALL_CHANGES_FOR_TABLE_SELECT_DIRECT = "SELECT cdc_data.[__$start_lsn], cdc_data.[__$seqval], cdc_data.[__$operation], cdc_data.[__$update_mask], cdc_data.[__$command_id], #, "
            + LSN_TIMESTAMP_SELECT_STATEMENT_JOIN;
    // FUNCTION mode's table-valued function already bounds its output to the requested LSN range internally, so
    // joining it against lsn_time_mapping here only changes how the commit timestamp is computed, not which rows
    // are returned - consistent with the same rewrite already applied to DIRECT mode (see debezium/dbz#1915).
    // The change-table join supplies __$command_id, which the function does not return. The same from and to
    // LSN are repeated on the join so the change table is limited to the requested range. The bounds stay in
    // the ON clause so a missing change-table row does not drop the function row.
    private static final String GET_ALL_CHANGES_FOR_TABLE_FROM_FUNCTION = "FROM #db.cdc.#function(?, ?, N'all update old') AS cdc_data "
            + "LEFT JOIN #db.cdc.lsn_time_mapping ltm WITH (NOLOCK) ON ltm.start_lsn = cdc_data.[__$start_lsn] "
            + "LEFT JOIN #db.cdc.#table AS ct ON ct.[__$start_lsn] = cdc_data.[__$start_lsn] AND ct.[__$seqval] = cdc_data.[__$seqval] "
            + "AND ct.[__$operation] = cdc_data.[__$operation] AND ct.[__$start_lsn] >= ? AND ct.[__$start_lsn] <= ?";
    private static final String GET_ALL_CHANGES_FOR_TABLE_FROM_DIRECT = "FROM #db.cdc.#table AS cdc_data WITH (NOLOCK) LEFT JOIN #db.cdc.lsn_time_mapping ltm WITH (NOLOCK) ON ltm.start_lsn = cdc_data.[__$start_lsn]";
    private static final String GET_ALL_CHANGES_FOR_TABLE_FROM_FUNCTION_ORDER_BY = "ORDER BY cdc_data.[__$start_lsn] ASC, ct.[__$command_id] ASC, cdc_data.[__$seqval] ASC, cdc_data.[__$operation] ASC";
    private static final String GET_ALL_CHANGES_FOR_TABLE_FROM_DIRECT_ORDER_BY = "ORDER BY cdc_data.[__$start_lsn] ASC, cdc_data.[__$command_id] ASC, cdc_data.[__$seqval] ASC, cdc_data.[__$operation] ASC";
    private static final String GET_CDC_CAPTURE_POLLING_INTERVAL = "SELECT pollinginterval FROM msdb.dbo.cdc_jobs WHERE database_id = DB_ID() AND job_type = N'capture'";
    private static final String GET_CDC_JOB_INFO = "{call sys.sp_cdc_help_jobs}";
    private static final String CDC_JOB_INFO_JOB_TYPE_COLUMN_NAME = "job_type";
    private static final String CDC_JOB_INFO_JOB_TYPE_CAPTURE_VALUE = "capture";
    private static final String CDC_JOB_INFO_POLLING_INTERVAL_COLUMN_NAME = "pollinginterval";
    private static final long DEFAULT_CDC_POLLING_INTERVAL_SECONDS = 5;
    private static final String GET_START_LSN_FOR_LAST_BATCH_SCANNED = "SELECT TOP 1 start_lsn from sys.dm_cdc_log_scan_sessions ORDER BY session_id DESC";
    private static final String START_LSN_INDICATING_EMPTY_BATCH = "00000000:00000000:0000\u0000";

    /**
     * Queries the list of captured column names and their change table identifiers in the given database.
     */
    private static final String GET_CAPTURED_COLUMNS = "SELECT object_id, column_name" +
            " FROM #db.cdc.captured_columns" +
            " ORDER BY object_id, column_id";

    /**
     * Queries the list of all column names and their change table identifiers in the given database.
     */
    private static final String GET_ALL_COLUMNS = "SELECT tables.object_id, columns.name" +
            " FROM #db.sys.columns columns" +
            " INNER JOIN #db.cdc.change_tables tables ON tables.source_object_id = columns.object_id" +
            " ORDER BY tables.object_id, columns.column_id";

    /**
     * Queries the list of capture instances in the given database.
     *
     * If two or more capture instances with the same start LSN are available for a given source table,
     * only the newest one that passes the capture instance filter is kept, see {@link #getChangeTables(String, Lsn)}.
     *
     * We use a query instead of {@code sys.sp_cdc_help_change_data_capture} because:
     *   1. The stored procedure doesn't allow filtering capture instances by start LSN.
     *   2. There is no way to use the result returned by a stored procedure in a query.
     */
    private static final String GET_CHANGE_TABLES = "SELECT OBJECT_SCHEMA_NAME(ct.source_object_id, DB_ID(?))," +
            " OBJECT_NAME(ct.source_object_id, DB_ID(?))," +
            " ct.capture_instance," +
            " ct.object_id," +
            " ct.start_lsn," +
            " ct.source_object_id" +
            " FROM #db.cdc.change_tables AS ct#" +
            " ORDER BY ct.source_object_id, ct.start_lsn, ct.create_date DESC";

    private static final String GET_NEW_CHANGE_TABLES = "SELECT * FROM #db.cdc.change_tables WHERE start_lsn BETWEEN ? AND ?";
    private static final String GET_MIN_LSN_FROM_ALL_CHANGE_TABLES = "select min(start_lsn) from #db.cdc.change_tables";
    private static final String GET_MAX_START_LSN_FROM_ALL_CHANGE_TABLES = "select max(start_lsn) from #db.cdc.change_tables";
    private static final String OPENING_QUOTING_CHARACTER = "[";
    private static final String CLOSING_QUOTING_CHARACTER = "]";

    private static final String URL_PATTERN = "jdbc:sqlserver://${" + JdbcConfiguration.HOSTNAME + "}";

    private final SqlServerConnectorConfig config;
    private final boolean useSingleDatabase;
    private final String getAllChangesForTable;
    private final int queryFetchSize;

    private final SqlServerDefaultValueConverter defaultValueConverter;

    private boolean optionRecompile;
    private boolean logScanSessionsFailureReported;

    private static final Field AGENT_STATUS_QUERY = Field.create("sqlserver.agent.status.query")
            .withDescription("Query to get the running status of the SQL Server Agent")
            .withDefault(
                    "SELECT CASE WHEN dss.[status]=4 THEN 1 ELSE 0 END AS isRunning FROM #db.sys.dm_server_services dss WHERE dss.[servicename] LIKE N'SQL Server Agent (%';");

    /**
     * Creates a new connection using the supplied configuration.
     *
     * @param config              {@link Configuration} instance, may not be null.
     * @param valueConverters     {@link SqlServerValueConverters} instance
     * @param skippedOperations   a set of {@link Envelope.Operation} to skip in streaming
     */
    public SqlServerConnection(SqlServerConnectorConfig config, SqlServerValueConverters valueConverters,
                               Set<Envelope.Operation> skippedOperations,
                               boolean useSingleDatabase) {
        super(config.getJdbcConfig(), createConnectionFactory(config.getJdbcConfig(), useSingleDatabase), OPENING_QUOTING_CHARACTER, CLOSING_QUOTING_CHARACTER);

        defaultValueConverter = new SqlServerDefaultValueConverter(this::connection, valueConverters);
        this.queryFetchSize = config.getQueryFetchSize();

        getAllChangesForTable = buildGetAllChangesForTableQuery(config.getDataQueryMode(), skippedOperations);

        this.config = config;
        this.useSingleDatabase = useSingleDatabase;

        this.optionRecompile = false;
    }

    /**
     * Creates a new connection using the supplied configuration.
     *
     * @param config              {@link Configuration} instance, may not be null.
     * @param valueConverters     {@link SqlServerValueConverters} instance
     * @param skippedOperations   a set of {@link Envelope.Operation} to skip in streaming
     * @param optionRecompile     Includes query option RECOMPILE on incremental snapshots
     */
    public SqlServerConnection(SqlServerConnectorConfig config, SqlServerValueConverters valueConverters,
                               Set<Envelope.Operation> skippedOperations, boolean useSingleDatabase,
                               boolean optionRecompile) {
        this(config, valueConverters, skippedOperations, useSingleDatabase);

        this.optionRecompile = optionRecompile;
    }

    @VisibleForTesting
    String buildGetAllChangesForTableQuery(SqlServerConnectorConfig.DataQueryMode dataQueryMode,
                                           Set<Envelope.Operation> skippedOperations) {
        boolean isDirectMode = dataQueryMode == SqlServerConnectorConfig.DataQueryMode.DIRECT;
        String result;
        List<String> where = new LinkedList<>();
        switch (dataQueryMode) {
            case FUNCTION:
                result = GET_ALL_CHANGES_FOR_TABLE_SELECT + " " + GET_ALL_CHANGES_FOR_TABLE_FROM_FUNCTION + " ";
                break;
            case DIRECT:
            default:
                result = GET_ALL_CHANGES_FOR_TABLE_SELECT_DIRECT + " " + GET_ALL_CHANGES_FOR_TABLE_FROM_DIRECT + " ";
                break;
        }

        if (isDirectMode) {
            // The seqval condition is a safeguard. Every command id observed so far maps to exactly one
            // seqval but that is not documented and the branch keeps the keyset correct if it ever stops holding.
            where.add("(([cdc_data].[__$start_lsn] = ? AND [cdc_data].[__$command_id] = ? AND [cdc_data].[__$seqval] = ? AND [cdc_data].[__$operation] > ?) " +
                    "OR ([cdc_data].[__$start_lsn] = ? AND [cdc_data].[__$command_id] = ? AND [cdc_data].[__$seqval] > ?) " +
                    "OR ([cdc_data].[__$start_lsn] = ? AND [cdc_data].[__$command_id] > ?) " +
                    "OR ([cdc_data].[__$start_lsn] > ?))");
            where.add("[cdc_data].[__$start_lsn] <= ?");
            // This branch is added for performance. Bounding the seek on both sides keeps it a range seek on the change table's
            // clustered index instead of a full table scan from the lower bound.
            where.add("[cdc_data].[__$start_lsn] >= ?");
        }
        else {
            where.add("(([cdc_data].[__$start_lsn] = ? AND ct.[__$command_id] = ? AND [cdc_data].[__$seqval] = ? AND [cdc_data].[__$operation] > ?) " +
                    "OR ([cdc_data].[__$start_lsn] = ? AND ct.[__$command_id] = ? AND [cdc_data].[__$seqval] > ?) " +
                    "OR ([cdc_data].[__$start_lsn] = ? AND ct.[__$command_id] > ?) " +
                    "OR ([cdc_data].[__$start_lsn] > ?))");
            where.add("[cdc_data].[__$start_lsn] <= ?");
        }

        if (hasSkippedOperations(skippedOperations)) {
            Set<String> skippedOps = new HashSet<>();
            skippedOperations.forEach((Envelope.Operation operation) -> {
                // This number are the __$operation number in the SQLServer
                // https://docs.microsoft.com/en-us/sql/relational-databases/system-functions/cdc-fn-cdc-get-all-changes-capture-instance-transact-sql?view=sql-server-ver15#table-returned
                switch (operation) {
                    case CREATE:
                        skippedOps.add("2");
                        break;
                    case UPDATE:
                        skippedOps.add("3");
                        skippedOps.add("4");
                        break;
                    case DELETE:
                        skippedOps.add("1");
                        break;
                }
            });
            // Both modes alias their result set as cdc_data now that FUNCTION mode also joins lsn_time_mapping.
            where.add(PREFIX_CDC_DATA + "[__$operation] NOT IN (" + String.join(",", skippedOps) + ")");
        }

        if (!where.isEmpty()) {
            result += " WHERE " + String.join(" AND ", where) + " ";
        }

        switch (dataQueryMode) {
            case FUNCTION:
                result += GET_ALL_CHANGES_FOR_TABLE_FROM_FUNCTION_ORDER_BY;
                break;
            case DIRECT:
                result += GET_ALL_CHANGES_FOR_TABLE_FROM_DIRECT_ORDER_BY;
                break;
        }

        return result;
    }

    private boolean hasSkippedOperations(Set<Envelope.Operation> skippedOperations) {
        if (!skippedOperations.isEmpty()) {
            for (Envelope.Operation operation : skippedOperations) {
                switch (operation) {
                    case CREATE:
                    case UPDATE:
                    case DELETE:
                        return true;
                }
            }
        }
        return false;
    }

    private static ConnectionFactory createConnectionFactory(SqlServerJdbcConfiguration config, boolean useSingleDatabase) {
        return JdbcConnection.patternBasedFactory(createUrlPattern(config, useSingleDatabase),
                SQLServerDriver.class.getName(),
                SqlServerConnection.class.getClassLoader(),
                JdbcConfiguration.PORT.withDefault(SqlServerConnectorConfig.PORT.defaultValueAsString()));
    }

    @VisibleForTesting
    protected static String createUrlPattern(SqlServerJdbcConfiguration config, boolean useSingleDatabase) {
        String pattern = URL_PATTERN;
        if (config.getInstance() != null) {
            pattern += "\\" + config.getInstance();
            if (config.getPortAsString() != null) {
                pattern += ":${" + JdbcConfiguration.PORT + "}";
            }
        }
        else {
            pattern += ":${" + JdbcConfiguration.PORT + "}";
        }
        if (useSingleDatabase) {
            pattern += ";databaseName=${" + JdbcConfiguration.DATABASE + "}";
        }

        return pattern;
    }

    /**
     * The {@code [} character is used in SQL Server's extended pattern syntax to define character ranges or sets.
     *
     * @see <a href="https://learn.microsoft.com/en-us/sql/t-sql/language-elements/like-transact-sql#pattern">
     *     SQL Server LIKE pattern syntax</a>
     */
    @Override
    protected Set<Character> getLikeWildcardCharacters() {
        return Stream.concat(super.getLikeWildcardCharacters().stream(), Stream.of('['))
                .collect(Collectors.toUnmodifiableSet());
    }

    /**
     * Returns a JDBC connection string for the current configuration.
     *
     * @return a {@code String} where the variables in {@code urlPattern} are replaced with values from the configuration
     */
    public String connectionString() {
        return connectionString(createUrlPattern(config.getJdbcConfig(), useSingleDatabase));
    }

    @Override
    public synchronized Connection connection(boolean executeOnConnect) throws SQLException {
        boolean connected = isConnected();
        Connection connection = super.connection(executeOnConnect);

        if (!connected) {
            connection.setAutoCommit(false);
        }

        return connection;
    }

    @Override
    public synchronized void reconnect() throws SQLException {
        // JdbcConnection#reconnect() bypasses connection(boolean) and would skip setAutoCommit(false).
        LOGGER.info("Reopening SQL Server JDBC connection");
        close();
        connection();
    }

    @Override
    public Set<TableId> getAllTableIds(String catalogName) throws SQLException {
        return super.getAllTableIds(catalogName);
    }

    /**
     * @return the current largest log sequence number
     */
    public Lsn getMaxLsn(String databaseName) throws SQLException {
        return queryAndMap(replaceDatabaseNamePlaceholder(GET_MAX_LSN, databaseName), singleResultMapper(rs -> {
            final Lsn ret = Lsn.valueOf(rs.getBytes(1));
            LOGGER.trace("Current maximum lsn is {}", ret);
            return ret;
        }, "Maximum LSN query must return exactly one value"));
    }

    /**
     * @return the largest start log sequence number of all change tables in the database,
     *         or {@link Lsn#NULL} if there are no change tables
     */
    public Lsn getMaxStartLsnOfChangeTables(String databaseName) throws SQLException {
        return queryAndMap(replaceDatabaseNamePlaceholder(GET_MAX_START_LSN_FROM_ALL_CHANGE_TABLES, databaseName), singleResultMapper(rs -> {
            final Lsn ret = Lsn.valueOf(rs.getBytes(1));
            LOGGER.trace("Maximum start lsn of change tables is {}", ret);
            return ret;
        }, "Maximum start LSN query must return exactly one value"));
    }

    /**
     * @return the log sequence number of the most recent transaction
     *         that isn't further than {@code maxOffset} from the beginning.
     */
    public Lsn getNthTransactionLsnFromBeginning(String databaseName, int maxOffset) throws SQLException {
        return prepareQueryAndMap(
                replaceDatabaseNamePlaceholder(GET_NTH_TRANSACTION_LSN_FROM_BEGINNING, databaseName),
                statement -> statement.setInt(1, maxOffset),
                singleResultMapper(rs -> {
                    final Lsn ret = Lsn.valueOf(rs.getBytes(1));
                    LOGGER.trace("Nth lsn from beginning is {}", ret);
                    return ret;
                }, "Nth LSN query must return exactly one value"));
    }

    /**
     * @return the log sequence number of the most recent transaction
     *         that isn't further than {@code maxOffset} from {@code lastLsn}.
     */
    public Lsn getNthTransactionLsnFromLast(String databaseName, Lsn lastLsn, int maxOffset) throws SQLException {
        return prepareQueryAndMap(replaceDatabaseNamePlaceholder(GET_NTH_TRANSACTION_LSN_FROM_LAST, databaseName), statement -> {
            statement.setInt(1, maxOffset);
            statement.setBytes(2, lastLsn.getBinary());
        }, singleResultMapper(rs -> {
            final Lsn ret = Lsn.valueOf(rs.getBytes(1));
            LOGGER.trace("Nth lsn from last is {}", ret);
            return ret;
        }, "Nth LSN query must return exactly one value"));
    }

    /**
     * @return the log sequence number of the most recent transaction.
     */
    public Lsn getMaxTransactionLsn(String databaseName) throws SQLException {
        return queryAndMap(replaceDatabaseNamePlaceholder(GET_MAX_TRANSACTION_LSN, databaseName), singleResultMapper(rs -> {
            final Lsn ret = Lsn.valueOf(rs.getBytes(1));
            LOGGER.trace("Max transaction lsn is {}", ret);
            return ret;
        }, "Max transaction LSN query must return exactly one value"));
    }

    /**
     * @return the smallest log sequence number of table
     */
    public Lsn getMinLsn(String databaseName, String changeTableName) throws SQLException {
        String query = replaceDatabaseNamePlaceholder(GET_MIN_LSN, databaseName);
        return prepareQueryAndMap(query, preparer -> {
            preparer.setString(1, changeTableName);
        }, singleResultMapper(rs -> {
            final Lsn ret = Lsn.valueOf(rs.getBytes(1));
            LOGGER.trace("Current minimum lsn is {}", ret);
            return ret;
        }, "Minimum LSN query must return exactly one value"));
    }

    /**
     * Provides all changes recorder by the SQL Server CDC capture process for a set of tables.
     *
     * @param changeTable - the requested table to obtain changes for
     * @param intervalFromLsn - closed lower bound of interval of changes to be provided
     * @param seqvalFromLsn - in-transaction sequence value to start after, pass {@link Lsn#ZERO} to fetch all sequence values
     * @param operationFrom - operation number to start after, pass 0 to fetch all operations
     * @param commandIdFrom - in-transaction command id to start after. Required in {@code direct} mode.
     *                        {@code null} is accepted in {@code function} mode for older offsets.
     * @param intervalToLsn  - closed upper bound of interval  of changes to be provided
     * @param maxRows - the max number of rows to return, pass 0 for no limit
     * @throws SQLException
     */
    public ResultSet getChangesForTable(SqlServerChangeTable changeTable, Lsn intervalFromLsn, Lsn seqvalFromLsn, int operationFrom,
                                        Integer commandIdFrom, Lsn intervalToLsn, int maxRows)
            throws SQLException {
        String query = buildGetAllChangesForTableQuery(changeTable, maxRows);

        // If the table was added in the middle of queried buffer we need
        // to adjust from to the first LSN available
        final Lsn fromLsn = getFromLsn(changeTable, intervalFromLsn);
        LOGGER.trace("Getting {} changes for table {} in range [{}-{}-{}-{}, {}]", maxRows > 0 ? "top " + maxRows : "", changeTable, fromLsn, commandIdFrom,
                seqvalFromLsn, operationFrom, intervalToLsn);

        PreparedStatement statement = connection().prepareStatement(query);
        statement.closeOnCompletion();

        if (queryFetchSize > 0) {
            statement.setFetchSize(queryFetchSize);
        }

        int paramIndex = 1;
        if (config.getDataQueryMode() == SqlServerConnectorConfig.DataQueryMode.FUNCTION) {
            // Older function-mode offsets have no command id; -1 is below every real command id.
            int commandId = commandIdFrom == null ? -1 : commandIdFrom;
            // fn_cdc_get_all_changes(from, to)
            statement.setBytes(paramIndex++, fromLsn.getBinary());
            statement.setBytes(paramIndex++, intervalToLsn.getBinary());
            // Same bounds on the change-table join.
            statement.setBytes(paramIndex++, fromLsn.getBinary());
            statement.setBytes(paramIndex++, intervalToLsn.getBinary());
            // (start_lsn = ? AND command_id = ? AND seqval = ? AND operation > ?)
            statement.setBytes(paramIndex++, fromLsn.getBinary());
            statement.setInt(paramIndex++, commandId);
            statement.setBytes(paramIndex++, seqvalFromLsn.getBinary());
            statement.setInt(paramIndex++, operationFrom);
            // OR (start_lsn = ? AND command_id = ? AND seqval > ?)
            statement.setBytes(paramIndex++, fromLsn.getBinary());
            statement.setInt(paramIndex++, commandId);
            statement.setBytes(paramIndex++, seqvalFromLsn.getBinary());
            // OR (start_lsn = ? AND command_id > ?)
            statement.setBytes(paramIndex++, fromLsn.getBinary());
            statement.setInt(paramIndex++, commandId);
            // OR (start_lsn > ?) AND start_lsn <= ?
            statement.setBytes(paramIndex++, fromLsn.getBinary());
            statement.setBytes(paramIndex++, intervalToLsn.getBinary());
        }
        else {
            if (commandIdFrom == null) {
                throw new IllegalStateException("command_id must not be null in direct mode");
            }

            // (start_lsn = ? AND command_id = ? AND seqval = ? AND operation > ?)
            statement.setBytes(paramIndex++, fromLsn.getBinary());
            statement.setInt(paramIndex++, commandIdFrom);
            statement.setBytes(paramIndex++, seqvalFromLsn.getBinary());
            statement.setInt(paramIndex++, operationFrom);
            // OR (start_lsn = ? AND command_id = ? AND seqval > ?)
            statement.setBytes(paramIndex++, fromLsn.getBinary());
            statement.setInt(paramIndex++, commandIdFrom);
            statement.setBytes(paramIndex++, seqvalFromLsn.getBinary());
            // OR (start_lsn = ? AND command_id > ?)
            statement.setBytes(paramIndex++, fromLsn.getBinary());
            statement.setInt(paramIndex++, commandIdFrom);
            // OR (start_lsn > ?)
            statement.setBytes(paramIndex++, fromLsn.getBinary());
            // AND start_lsn <= ? AND start_lsn >= ?
            statement.setBytes(paramIndex++, intervalToLsn.getBinary());
            statement.setBytes(paramIndex++, fromLsn.getBinary());
        }

        return statement.executeQuery();
    }

    /**
     * Fills table-specific placeholders in the CDC change query template.
     */
    @VisibleForTesting
    String buildGetAllChangesForTableQuery(SqlServerChangeTable changeTable, int maxRows) {
        String databaseName = changeTable.getSourceTableId().catalog();
        // Both modes alias their result set as cdc_data, so captured columns are qualified the same way.
        String capturedColumns = changeTable.getCapturedColumns().stream().map(this::quoteIdentifier)
                .map(column -> PREFIX_CDC_DATA + column)
                .collect(Collectors.joining(", "));

        String query = replaceDatabaseNamePlaceholder(getAllChangesForTable, databaseName)
                .replaceFirst(STATEMENTS_PLACEHOLDER, Matcher.quoteReplacement(capturedColumns));

        query = switch (config.getDataQueryMode()) {
            case FUNCTION -> query
                    .replace(FUNCTION_NAME_PLACEHOLDER, quoteIdentifier(GET_ALL_CHANGES_FUNCTION_PREFIX.concat(changeTable.getCaptureInstance())))
                    .replace(TABLE_NAME_PLACEHOLDER, quoteIdentifier(changeTable.getChangeTableId().table()));
            case DIRECT ->
                query.replace(TABLE_NAME_PLACEHOLDER, quoteIdentifier(changeTable.getChangeTableId().table()));
        };

        if (maxRows > 0) {
            query = query.replace("SELECT ", String.format("SELECT TOP %d ", maxRows));
        }
        return query;
    }

    private Lsn getFromLsn(SqlServerChangeTable changeTable, Lsn intervalFromLsn) throws SQLException {
        Lsn fromLsn = changeTable.getStartLsn().compareTo(intervalFromLsn) > 0 ? changeTable.getStartLsn() : intervalFromLsn;
        return fromLsn.getBinary() != null ? fromLsn : getMinLsn(changeTable.getSourceTableId().catalog(), changeTable.getCaptureInstance());
    }

    /**
     * Obtain the next available position in the database log.
     *
     * @param databaseName - the name of the database that the LSN belongs to
     * @param lsn - LSN of the current position
     * @return LSN of the next position in the database
     * @throws SQLException
     */
    public Lsn incrementLsn(String databaseName, Lsn lsn) throws SQLException {
        return prepareQueryAndMap(replaceDatabaseNamePlaceholder(INCREMENT_LSN, databaseName), statement -> {
            statement.setBytes(1, lsn.getBinary());
        }, singleResultMapper(rs -> {
            final Lsn ret = Lsn.valueOf(rs.getBytes(1));
            LOGGER.trace("Increasing lsn from {} to {}", lsn, ret);
            return ret;
        }, "Increment LSN query must return exactly one value"));
    }

    /**
     * Check if the user with which connection object is created has
     * access to CDC table.
     *
     * @return boolean indicating the presence/absence of access
     */
    public boolean checkIfConnectedUserHasAccessToCDCTable(String databaseName) throws SQLException {
        final AtomicBoolean userHasAccess = new AtomicBoolean();
        final String query = replaceDatabaseNamePlaceholder("EXEC #db.sys.sp_cdc_help_change_data_capture", databaseName);
        this.query(query, rs -> userHasAccess.set(rs.next()));
        if (!userHasAccess.get()) {
            LOGGER.info("No CDC-tracked tables found via sp_cdc_help_change_data_capture for database '{}'. Performing fallback access check via cdc.change_tables.",
                    databaseName);
            try {
                final String cdcTablesQuery = replaceDatabaseNamePlaceholder(
                        "SELECT COUNT(*) FROM #db.cdc.change_tables", databaseName);
                queryAndMap(cdcTablesQuery, rs -> {
                    // query succeeded → user can access the CDC schema
                    // (0 rows means no tables tracked yet, but access is valid)
                    userHasAccess.set(true);
                    return null;
                });
            }
            catch (SQLException e) {
                // query failed → user cannot access the CDC schema
                LOGGER.debug("User does not have access to CDC schema in database '{}'", databaseName, e);
            }
        }
        return userHasAccess.get();
    }

    public List<SqlServerChangeTable> getChangeTables(String databaseName) throws SQLException {
        return getChangeTables(databaseName, Lsn.NULL);
    }

    public List<SqlServerChangeTable> getChangeTables(String databaseName, Lsn toLsn) throws SQLException {
        String sqlTemplate = !config.isOverrideCdcColumnFilter() ? GET_CAPTURED_COLUMNS : GET_ALL_COLUMNS;

        Map<Integer, List<String>> columns = queryAndMap(
                replaceDatabaseNamePlaceholder(sqlTemplate, databaseName),
                rs -> {
                    Map<Integer, List<String>> result = new HashMap<>();
                    while (rs.next()) {
                        int changeTableObjectId = rs.getInt(1);
                        if (!result.containsKey(changeTableObjectId)) {
                            result.put(changeTableObjectId, new LinkedList<>());
                        }

                        result.get(changeTableObjectId).add(rs.getString(2));
                    }
                    return result;
                });
        final ResultSetMapper<List<SqlServerChangeTable>> mapper = rs -> {
            final List<SqlServerChangeTable> changeTables = new ArrayList<>();
            int previousSourceObjectId = 0;
            Lsn previousStartLsn = null;
            while (rs.next()) {
                final String captureInstance = rs.getString(3);
                if (!config.getCaptureInstanceFilter().test(captureInstance)) {
                    continue;
                }
                final int sourceObjectId = rs.getInt(6);
                final Lsn startLsn = Lsn.valueOf(rs.getBytes(5));
                // Rows of one (source table, start LSN) pair arrive newest first; keep only the first one
                // that passed the filter, so an excluded capture instance cannot shadow an included one
                if (sourceObjectId == previousSourceObjectId && startLsn.equals(previousStartLsn)) {
                    continue;
                }
                previousSourceObjectId = sourceObjectId;
                previousStartLsn = startLsn;
                int changeTableObjectId = rs.getInt(4);
                changeTables.add(
                        new SqlServerChangeTable(
                                new TableId(databaseName, rs.getString(1), rs.getString(2)),
                                captureInstance,
                                changeTableObjectId,
                                startLsn,
                                columns.get(changeTableObjectId)));
            }
            return changeTables;
        };

        String query = replaceDatabaseNamePlaceholder(GET_CHANGE_TABLES, databaseName);

        if (toLsn.isAvailable()) {
            return prepareQueryAndMap(query.replace(STATEMENTS_PLACEHOLDER, " WHERE ct.start_lsn <= ?"),
                    ps -> {
                        ps.setString(1, databaseName);
                        ps.setString(2, databaseName);
                        ps.setBytes(3, toLsn.getBinary());
                    },
                    mapper);
        }
        else {
            return prepareQueryAndMap(query.replace(STATEMENTS_PLACEHOLDER, ""),
                    ps -> {
                        ps.setString(1, databaseName);
                        ps.setString(2, databaseName);
                    },
                    mapper);
        }
    }

    public List<SqlServerChangeTable> getNewChangeTables(String databaseName, Lsn fromLsn, Lsn toLsn) throws SQLException {
        final String query = replaceDatabaseNamePlaceholder(GET_NEW_CHANGE_TABLES, databaseName);

        return prepareQueryAndMap(query,
                ps -> {
                    ps.setBytes(1, fromLsn.getBinary());
                    ps.setBytes(2, toLsn.getBinary());
                },
                rs -> {
                    final List<SqlServerChangeTable> changeTables = new ArrayList<>();
                    while (rs.next()) {
                        final String captureInstance = rs.getString(4);
                        if (!config.getCaptureInstanceFilter().test(captureInstance)) {
                            continue;
                        }
                        changeTables.add(new SqlServerChangeTable(
                                captureInstance,
                                rs.getInt(1),
                                Lsn.valueOf(rs.getBytes(5))));
                    }
                    return changeTables;
                });
    }

    public Table getTableSchemaFromTable(String databaseName, SqlServerChangeTable changeTable) throws SQLException {
        final DatabaseMetaData metadata = connection().getMetaData();

        List<Column> columns = new ArrayList<>();
        try (ResultSet rs = metadata.getColumns(
                databaseName,
                changeTable.getSourceTableId().schema(),
                changeTable.getSourceTableId().table(),
                null)) {
            while (rs.next()) {
                readTableColumn(rs, changeTable.getSourceTableId(), null).ifPresent(ce -> {
                    // Filter out columns not included in the change table.
                    if (changeTable.getCapturedColumns().contains(ce.name())) {
                        columns.add(ce.create());
                    }
                });
            }
        }

        final List<String> pkColumnNames = readPrimaryKeyOrUniqueIndexNames(metadata, changeTable.getSourceTableId()).stream()
                .filter(column -> changeTable.getCapturedColumns().contains(column))
                .collect(Collectors.toList());
        Collections.sort(columns);
        return Table.editor()
                .tableId(changeTable.getSourceTableId())
                .addColumns(columns)
                .setPrimaryKeyNames(pkColumnNames)
                .create();
    }

    public String getNameOfChangeTable(String captureName) {
        return captureName + "_CT";
    }

    /**
     * Retrieve the name of the database in the original case as it's defined on the server.
     *
     * Although SQL Server supports case-insensitive collations, the connector uses the database name to build the
     * produced records' source info and, subsequently, the keys of its committed offset messages. This value
     * must remain the same during the lifetime of the connector regardless of the case used in the connector
     * configuration.
     */
    public String retrieveRealDatabaseName(String databaseName) {
        try {
            return prepareQueryAndMap(GET_DATABASE_NAME,
                    ps -> ps.setString(1, databaseName),
                    singleResultMapper(rs -> rs.getString(1),
                            "Could not retrieve exactly one database name for '" + databaseName
                                    + "'. The database may not exist or the name matched more than one entry."));
        }
        catch (SQLException e) {
            throw new RuntimeException("Couldn't obtain database name for '" + databaseName + "'", e);
        }
    }

    /**
     * Retrieves all {@code TableId}s across all configured databases.
     *
     * @param databaseNames the list of database names to query
     * @return set of all table ids for existing table objects
     * @throws SQLException if a database exception occurred
     */
    public Set<TableId> getAllTableIds(Collection<String> databaseNames) throws SQLException {
        final Set<TableId> tableIds = new HashSet<>();

        for (String databaseName : databaseNames) {
            tableIds.addAll(readTableNames(databaseName, null, null, new String[]{ "TABLE" }));
        }

        return tableIds;
    }

    @Override
    protected boolean isTableUniqueIndexIncluded(String indexName, String columnName) {
        // SQL Server provides indices also without index name
        // so we need to ignore them
        return indexName != null;
    }

    @Override
    public Object getColumnValue(ResultSet rs, int columnIndex, Column column, Table table) throws SQLException {
        final ResultSetMetaData metaData = rs.getMetaData();
        final int columnType = metaData.getColumnType(columnIndex);

        if (columnType == Types.TIME) {
            return rs.getTimestamp(columnIndex);
        }
        else if (columnType == Types.TIMESTAMP) {
            return rs.getObject(columnIndex, LocalDateTime.class);
        }
        else if (columnType == microsoft.sql.Types.VECTOR) {
            // getObject() without a target type returns the raw bytes of the vector
            return rs.getObject(columnIndex, Vector.class);
        }
        else {
            return super.getColumnValue(rs, columnIndex, column, table);
        }
    }

    // NOTE: fix for DBZ-7359
    @Override
    public void setQueryColumnValue(PreparedStatement statement, Column column, int pos, Object value) throws SQLException {
        if (column.typeUsesCharset()) {
            // For mappings between sqlserver and JDBC types see -
            // https://learn.microsoft.com/en-us/sql/connect/jdbc/using-basic-data-types?view=sql-server-ver16
            // For details on the methods to use with respect to the `sendStringParametersAsUnicode` JDBC property, see -
            // https://learn.microsoft.com/en-us/sql/connect/jdbc/setting-the-connection-properties?view=sql-server-ver16
            // "An application should use the setNString, setNCharacterStream, and setNClob national character methods
            // of the SQLServerPreparedStatement and SQLServerCallableStatement classes for the NCHAR, NVARCHAR, and
            // LONGNVARCHAR JDBC data types."
            switch (column.jdbcType()) {
                case Types.NCHAR:
                    if (value instanceof String) {
                        statement.setNString(pos, (String) value);
                    }
                    else {
                        // not set, fall back on default implementation.
                        super.setQueryColumnValue(statement, column, pos, value);
                    }
                    break;
                case Types.NVARCHAR:
                    if (value instanceof String) {
                        statement.setNCharacterStream(pos, new StringReader((String) value));
                    }
                    else if (value instanceof Reader) {
                        statement.setNCharacterStream(pos, (Reader) value);
                    }
                    else {
                        // not set, fall back on default implementation.
                        super.setQueryColumnValue(statement, column, pos, value);
                    }
                    break;
                case Types.LONGNVARCHAR:
                    if (value instanceof String) {
                        // we'll fall back on nvarchar handling
                        statement.setNCharacterStream(pos, new StringReader((String) value));
                    }
                    else if (value instanceof Reader) {
                        // we'll fall back on nvarchar handling
                        statement.setNCharacterStream(pos, (Reader) value);
                    }
                    else if (value instanceof NClob) {
                        statement.setNClob(pos, (NClob) value);
                    }
                    else {
                        // not set, fall back on default implementation.
                        super.setQueryColumnValue(statement, column, pos, value);
                    }
                    break;
                default:
                    // not set, fall back on default implementation.
                    super.setQueryColumnValue(statement, column, pos, value);
                    break;
            }
        }
        else {
            // not set, fall back on default implementation.
            super.setQueryColumnValue(statement, column, pos, value);
        }
    }

    @Override
    protected ColumnEditor overrideColumn(ColumnEditor column) {
        return resolveJdbcTypeFromName(column);
    }

    /**
     * Column metadata reports the VECTOR type as SQL_VARIANT and the JSON type as GEOMETRY;
     * the real type is identified by its name.
     */
    static ColumnEditor resolveJdbcTypeFromName(ColumnEditor column) {
        if ("vector".equalsIgnoreCase(column.typeName())) {
            column.jdbcType(microsoft.sql.Types.VECTOR);
        }
        else if ("json".equalsIgnoreCase(column.typeName())) {
            column.jdbcType(microsoft.sql.Types.JSON);
        }
        return column;
    }

    @Override
    public String getQueryParameterPlaceholder(Column column) {
        if ("datetime".equalsIgnoreCase(column.typeName())) {
            return "CAST(? AS datetime)";
        }
        return super.getQueryParameterPlaceholder(column);
    }

    @Override
    public String buildSelectWithRowLimits(TableId tableId, int limit, String projection, Optional<String> condition,
                                           Optional<String> additionalCondition, String orderBy, Optional<String> tableAlias) {
        final StringBuilder sql = new StringBuilder("SELECT TOP ");
        sql
                .append(limit)
                .append(' ')
                .append(projection)
                .append(" FROM ");
        sql.append(quotedTableIdString(tableId));
        if (condition.isPresent()) {
            sql
                    .append(" WHERE ")
                    .append(condition.get());
            if (additionalCondition.isPresent()) {
                sql.append(" AND ");
                sql.append(additionalCondition.get());
            }
        }
        else if (additionalCondition.isPresent()) {
            sql.append(" WHERE ");
            sql.append(additionalCondition.get());
        }
        sql
                .append(" ORDER BY ")
                .append(orderBy);
        if (this.optionRecompile) {
            sql
                    .append(" OPTION(RECOMPILE)");
        }
        return sql.toString();
    }

    @Override
    public String buildSelectRowCount(TableId tableId) {
        // COUNT returns a 32-bit int in T-SQL and overflows with "Arithmetic overflow error converting expression
        // to data type int" on tables with more than Integer.MAX_VALUE rows, before any value reaches the driver.
        // COUNT_BIG returns a bigint and is the documented remedy.
        return "SELECT COUNT_BIG(1) FROM %s".formatted(quotedTableIdString(tableId));
    }

    @Override
    public Optional<Boolean> nullsSortLast() {
        // "Null values are treated as the lowest possible values"
        // https://learn.microsoft.com/en-us/sql/t-sql/queries/select-order-by-clause-transact-sql?view=sql-server-ver16
        return Optional.of(false);
    }

    @Override
    public String quotedTableIdString(TableId tableId) {
        return Stream.of(tableId.catalog(), tableId.schema(), tableId.table())
                .map(this::quoteIdentifier)
                .collect(Collectors.joining("."));
    }

    @Override
    public OptionalLong readRowCountEstimate(TableId tableId) {
        // sys.partitions.rows holds the maintained row count for the heap or clustered index (index_id 0 or 1).
        // It is read from the target database's catalog and only relies on the metadata visibility that
        // db_datareader already grants (no VIEW DATABASE STATE required). Best-effort: only used when no filter is present.
        final String query = "SELECT SUM(p.rows) FROM " + quoteIdentifier(tableId.catalog())
                + ".sys.partitions p WHERE p.object_id = OBJECT_ID(?) AND p.index_id IN (0, 1)";
        try {
            return prepareQueryAndMap(query,
                    statement -> statement.setString(1, quotedTableIdString(tableId)),
                    rs -> {
                        if (rs.next()) {
                            final long estimate = rs.getLong(1);
                            return rs.wasNull() ? OptionalLong.empty() : OptionalLong.of(estimate);
                        }
                        return OptionalLong.empty();
                    });
        }
        catch (SQLException e) {
            LOGGER.warn("Unable to read row count estimate for table '{}' from sys.partitions; incremental snapshot will fall back to an exact count", tableId, e);
            return OptionalLong.empty();
        }
    }

    private String replaceDatabaseNamePlaceholder(String sql, String databaseName) {
        return sql.replace(DATABASE_NAME_PLACEHOLDER, quoteIdentifier(databaseName));
    }

    public SqlServerDefaultValueConverter getDefaultValueConverter() {
        return defaultValueConverter;
    }

    public boolean isAgentRunning(String databaseName) throws SQLException {
        final String query = replaceDatabaseNamePlaceholder(config().getString(AGENT_STATUS_QUERY), databaseName);
        return queryAndMap(query,
                singleResultMapper(rs -> rs.getBoolean(1), true,
                        "Configured SQL Server Agent status query \"" + query + "\" "
                                + "did not return the expected single row indicating whether the SQL Server Agent is running. "
                                + "If this query is not applicable to your SQL Server deployment, override 'database.sqlserver.agent.status.query' "
                                + "with a query appropriate for your deployment."));
    }

    @Override
    public Optional<Instant> getCurrentTimestamp() throws SQLException {
        return queryAndMap("SELECT SYSDATETIMEOFFSET()",
                rs -> rs.next() ? Optional.of(rs.getObject(1, OffsetDateTime.class).toInstant()) : Optional.empty());
    }

    public boolean validateLogPosition(Partition partition, OffsetContext offset, CommonConnectorConfig config) {

        final Lsn storedLsn = ((SqlServerOffsetContext) offset).getChangePosition().getCommitLsn();

        final String oldestFirstChangeQuery = replaceDatabaseNamePlaceholder(GET_MIN_LSN_FROM_ALL_CHANGE_TABLES, ((SqlServerPartition) partition).getDatabaseName());

        try {

            final String oldestScn = singleOptionalValue(oldestFirstChangeQuery, rs -> rs.getString(1));

            if (oldestScn == null) {
                return false;
            }

            LOGGER.info("Oldest SCN in logs is '{}'", oldestScn);
            LOGGER.info("Stored LSN is '{}'", storedLsn);
            if (storedLsn == null || !storedLsn.isAvailable()) {
                final SnapshotterService snapshotterService = config.getServiceRegistry().tryGetService(SnapshotterService.class);
                if (snapshotterService != null && snapshotterService.getSnapshotter().shouldSnapshotOnDataError()) {
                    // A NULL offset can't tell whether CDC data was purged since it was recorded, so let a
                    // snapshotter that snapshots on data errors take a new snapshot instead of silently missing changes.
                    LOGGER.warn("Stored LSN is NULL so it cannot be verified that no change data was purged; a new snapshot is needed.");
                    return false;
                }
                LOGGER.warn("Stored LSN is NULL so it cannot be verified that no change data was purged since it was recorded.");
                return true;
            }
            return Lsn.valueOf(oldestScn).compareTo(storedLsn) <= 0;
        }
        catch (SQLException e) {
            throw new DebeziumException("Unable to get last available log position", e);
        }
    }

    public <T> T singleOptionalValue(String query, ResultSetExtractor<T> extractor) throws SQLException {
        return queryAndMap(query, rs -> rs.next() ? extractor.apply(rs) : null);
    }

    public Duration getCdcCapturePollingInterval() {
        Long interval;
        try {
            interval = queryAndMap(GET_CDC_CAPTURE_POLLING_INTERVAL, rs -> rs.next() ? rs.getLong(1) : null);
        }
        catch (SQLException cdcJobsException) {
            LOGGER.debug("Unable to read the CDC capture polling interval from msdb.dbo.cdc_jobs", cdcJobsException);
            try {
                interval = getCdcCapturePollingIntervalFromHelpJobs();
            }
            catch (SQLException helpJobsException) {
                LOGGER.debug("Unable to read the CDC capture polling interval using sys.sp_cdc_help_jobs", helpJobsException);
                LOGGER.warn("Unable to read the CDC capture polling interval, using the default of {} seconds. "
                        + "Grant SELECT on msdb.dbo.cdc_jobs to the connector user to use the configured interval. Cause: {}",
                        DEFAULT_CDC_POLLING_INTERVAL_SECONDS, cdcJobsException.getMessage());
                return Duration.ofSeconds(DEFAULT_CDC_POLLING_INTERVAL_SECONDS);
            }
        }
        if (interval == null || interval <= 0) {
            LOGGER.info("CDC capture polling interval is {} (e.g. Azure SQL Database); using default of {} seconds",
                    interval, DEFAULT_CDC_POLLING_INTERVAL_SECONDS);
            return Duration.ofSeconds(DEFAULT_CDC_POLLING_INTERVAL_SECONDS);
        }
        return Duration.ofSeconds(interval);
    }

    private Long getCdcCapturePollingIntervalFromHelpJobs() throws SQLException {
        final AtomicReference<Long> interval = new AtomicReference<>();
        call(GET_CDC_JOB_INFO, null, rs -> {
            while (rs.next()) {
                if (CDC_JOB_INFO_JOB_TYPE_CAPTURE_VALUE.equals(rs.getString(CDC_JOB_INFO_JOB_TYPE_COLUMN_NAME))) {
                    interval.set(rs.getLong(CDC_JOB_INFO_POLLING_INTERVAL_COLUMN_NAME));
                }
            }
        });
        return interval.get();
    }

    public boolean didTransactionEnd() {
        try {
            Optional<String> startLsn = queryAndMap(GET_START_LSN_FOR_LAST_BATCH_SCANNED,
                    rs -> rs.next() ? Optional.of(rs.getString(1)) : Optional.empty());
            logScanSessionsFailureReported = false;
            return startLsn.isPresent() && startLsn.get().equals(START_LSN_INDICATING_EMPTY_BATCH);
        }
        catch (SQLException e) {
            if (!logScanSessionsFailureReported) {
                logScanSessionsFailureReported = true;
                LOGGER.warn("Unable to query sys.dm_cdc_log_scan_sessions, the transaction END event is emitted when the next transaction arrives. "
                        + "Grant VIEW DATABASE PERFORMANCE STATE to the connector user to emit it as soon as the transaction ends. Cause: {}",
                        e.getMessage());
            }
            LOGGER.debug("Exception caught while querying sys.dm_cdc_log_scan_sessions", e);
            return false;
        }
    }
}
