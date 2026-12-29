/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.debezium.connector.postgresql.connection;

import java.nio.charset.Charset;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.time.DateTimeException;
import java.time.Duration;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.ConnectException;
import org.postgresql.core.BaseConnection;
import org.postgresql.jdbc.PgConnection;
import org.postgresql.jdbc.TimestampUtils;
import org.postgresql.replication.LogSequenceNumber;
import org.postgresql.util.PSQLState;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.DebeziumException;
import io.debezium.annotation.VisibleForTesting;
import io.debezium.config.CommonConnectorConfig;
import io.debezium.config.Configuration;
import io.debezium.connector.postgresql.PgOid;
import io.debezium.connector.postgresql.PostgresConnectorConfig;
import io.debezium.connector.postgresql.PostgresOffsetContext;
import io.debezium.connector.postgresql.PostgresType;
import io.debezium.connector.postgresql.PostgresValueConverter;
import io.debezium.connector.postgresql.TypeRegistry;
import io.debezium.connector.postgresql.spi.SlotState;
import io.debezium.data.SpecialValueDecimal;
import io.debezium.jdbc.JdbcConfiguration;
import io.debezium.jdbc.JdbcConnection;
import io.debezium.pipeline.source.snapshot.incremental.ChunkQueryBuilder;
import io.debezium.pipeline.source.snapshot.incremental.RowValueConstructorChunkQueryBuilder;
import io.debezium.pipeline.spi.OffsetContext;
import io.debezium.pipeline.spi.Partition;
import io.debezium.relational.Column;
import io.debezium.relational.ColumnEditor;
import io.debezium.relational.RelationalDatabaseConnectorConfig;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import io.debezium.relational.Tables;
import io.debezium.spi.schema.DataCollectionId;
import io.debezium.util.Clock;
import io.debezium.util.Metronome;

/**
 * {@link JdbcConnection} connection extension used for connecting to Postgres instances.
 *
 * @author Horia Chiorean
 */
public class PostgresConnection extends JdbcConnection {

    public static final String CONNECTION_STREAMING = "Debezium Streaming";
    public static final String CONNECTION_SLOT_INFO = "Debezium Slot Info";
    public static final String CONNECTION_DROP_SLOT = "Debezium Drop Slot";
    public static final String CONNECTION_VALIDATE_CONNECTION = "Debezium Validate Connection";
    public static final String CONNECTION_HEARTBEAT = "Debezium Heartbeat";
    public static final String CONNECTION_GENERAL = "Debezium General";

    private static final Pattern FUNCTION_DEFAULT_PATTERN = Pattern.compile("^[(]?[A-Za-z0-9_.]+\\((?:.+(?:, ?.+)*)?\\)");
    private static final Pattern EXPRESSION_DEFAULT_PATTERN = Pattern.compile("\\(+(?:.+(?:[+ - * / < > = ~ ! @ # % ^ & | ` ?] ?.+)+)+\\)");
    private static Logger LOGGER = LoggerFactory.getLogger(PostgresConnection.class);

    private static final String URL_PATTERN = "jdbc:postgresql://${" + JdbcConfiguration.HOSTNAME + "}:${"
            + JdbcConfiguration.PORT + "}/${" + JdbcConfiguration.DATABASE + "}";
    protected static final ConnectionFactory FACTORY = JdbcConnection.patternBasedFactory(URL_PATTERN,
            org.postgresql.Driver.class.getName(),
            PostgresConnection.class.getClassLoader(), JdbcConfiguration.PORT.withDefault(PostgresConnectorConfig.PORT.defaultValueAsString()));

    /**
     * Obtaining a replication slot may fail if there's a pending transaction. We're retrying to get a slot for 30 min.
     */
    private static final int MAX_ATTEMPTS_FOR_OBTAINING_REPLICATION_SLOT = 900;

    private static final Duration PAUSE_BETWEEN_REPLICATION_SLOT_RETRIEVAL_ATTEMPTS = Duration.ofSeconds(2);

    private final TypeRegistry typeRegistry;
    private final PostgresDefaultValueConverter defaultValueConverter;
    private final boolean includeSchemaComments;

    /**
     * Creates a Postgres connection using the supplied configuration.
     * If the connection needs to resolve data types, it needs to create both {@link TypeRegistry} and {@link PostgresValueConverter}
     * in advance, and pass them to this constructor.
     *
     * @param config {@link Configuration} instance, may not be null.
     * @param typeRegistry an already-primed {@link TypeRegistry} instance
     * @param valueConverterBuilder supplies a configured {@link PostgresValueConverter} for a given {@link TypeRegistry};
     *            may be null when no default value converter is needed, in which case the constructor does not connect
     * @param connectionUsage a symbolic name of the connection to be tracked in monitoring tools
     */
    public PostgresConnection(JdbcConfiguration config, TypeRegistry typeRegistry, PostgresValueConverterBuilder valueConverterBuilder, String connectionUsage) {
        this(config, typeRegistry, valueConverterBuilder, connectionUsage, false);
    }

    public PostgresConnection(JdbcConfiguration config, TypeRegistry typeRegistry, PostgresValueConverterBuilder valueConverterBuilder, String connectionUsage,
                              boolean includeSchemaComments) {
        super(addDefaultSettings(config, connectionUsage), FACTORY, PostgresConnection::validateServerVersion, "\"", "\"");
        this.includeSchemaComments = includeSchemaComments;

        this.typeRegistry = typeRegistry;
        if (Objects.isNull(typeRegistry) || Objects.isNull(valueConverterBuilder)) {
            this.defaultValueConverter = null;
        }
        else {
            this.defaultValueConverter = initializeAndCloseOnFailure(() -> {
                final PostgresValueConverter valueConverter = valueConverterBuilder.build(this.typeRegistry);
                return new PostgresDefaultValueConverter(valueConverter, this.getTimestampUtils(), typeRegistry);
            });
        }
    }

    public static TypeRegistry createTypeRegistry(JdbcConfiguration config) {
        return createTypeRegistry(config, Collections.emptySet());
    }

    /**
     * Creates a {@link TypeRegistry} pre-loaded only with types from the given schemas.
     * {@code pg_catalog} and {@code information_schema} are always included.
     * Pass an empty set to load all schemas.
     *
     * @param config       {@link JdbcConfiguration} instance, may not be null.
     * @param schemaFilter schema names to pre-load types from; empty means all schemas
     */
    public static TypeRegistry createTypeRegistry(JdbcConfiguration config, Set<String> schemaFilter) {
        try (PostgresConnection connection = new PostgresConnection(config, PostgresConnection.CONNECTION_GENERAL)) {
            return new TypeRegistry(connection, schemaFilter);
        }
        catch (DebeziumException e) {
            throw new DebeziumException("Failed to create TypeRegistry", e);
        }
    }

    /**
     * Create a Postgres connection using the supplied configuration and {@link TypeRegistry}
     * @param config {@link Configuration} instance, may not be null.
     * @param typeRegistry an existing/already-primed {@link TypeRegistry} instance
     * @param connectionUsage a symbolic name of the connection to be tracked in monitoring tools
     */
    public PostgresConnection(PostgresConnectorConfig config, TypeRegistry typeRegistry, String connectionUsage) {
        super(addDefaultSettings(config.getJdbcConfig(), connectionUsage),
                FACTORY,
                PostgresConnection::validateServerVersion,
                "\"", "\"");
        this.includeSchemaComments = config.isSchemaCommentsHistoryEnabled();

        if (Objects.isNull(typeRegistry)) {
            this.typeRegistry = null;
            this.defaultValueConverter = null;
        }
        else {
            this.typeRegistry = typeRegistry;
            this.defaultValueConverter = initializeAndCloseOnFailure(() -> {
                final PostgresValueConverter valueConverter = PostgresValueConverter.of(config, this.getDatabaseCharset(), typeRegistry);
                return new PostgresDefaultValueConverter(valueConverter, this.getTimestampUtils(), typeRegistry);
            });
        }
    }

    /**
     * Creates a Postgres connection using the supplied configuration.
     * The connector is the regular one without datatype resolution capabilities.
     *
     * @param config {@link Configuration} instance, may not be null.
     * @param connectionUsage a symbolic name of the connection to be tracked in monitoring tools
     */
    public PostgresConnection(JdbcConfiguration config, String connectionUsage) {
        this(config, null, null, connectionUsage);
    }

    static JdbcConfiguration addDefaultSettings(JdbcConfiguration configuration, String connectionUsage) {
        // we require Postgres 9.4 as the minimum server version since that's where logical replication was first introduced
        return JdbcConfiguration.adapt(configuration.edit()
                .with("assumeMinServerVersion", "9.4")
                .with("ApplicationName", connectionUsage)
                .build());
    }

    /**
     * Returns a JDBC connection string for the current configuration.
     *
     * @return a {@code String} where the variables in {@code urlPattern} are replaced with values from the configuration
     */
    public String connectionString() {
        String factory = config().getString(JdbcConfiguration.CONNECTION_FACTORY_CLASS);
        if (factory != null) {
            return "{" + factory + "}" + connectionString(URL_PATTERN);
        }
        return connectionString(URL_PATTERN);
    }

    /**
     * Prints out information about the REPLICA IDENTITY status of a table.
     * This in turn determines how much information is available for UPDATE and DELETE operations for logical replication.
     *
     * @param tableId the identifier of the table
     * @return the replica identity information; never null
     * @throws SQLException if there is a problem obtaining the replica identity information for the given table
     */
    @VisibleForTesting
    public ReplicaIdentityInfo readReplicaIdentityInfo(TableId tableId) throws SQLException {
        String statement = "SELECT relreplident FROM pg_catalog.pg_class c " +
                "LEFT JOIN pg_catalog.pg_namespace n ON c.relnamespace=n.oid " +
                "WHERE n.nspname=? and c.relname=?";
        String schema = tableId.schema() != null && tableId.schema().length() > 0 ? tableId.schema() : "public";
        StringBuilder replIdentity = new StringBuilder();
        prepareQuery(statement, stmt -> {
            stmt.setString(1, schema);
            stmt.setString(2, tableId.table());
        }, rs -> {
            if (rs.next()) {
                replIdentity.append(rs.getString(1));
            }
            else {
                LOGGER.warn("Cannot determine REPLICA IDENTITY information for table '{}'", tableId);
            }
        });
        return new ReplicaIdentityInfo(ReplicaIdentityInfo.ReplicaIdentity.parseFromDB(replIdentity.toString()));
    }

    /**
     * This query retrieves information about the INDEX as long as replica identity is configure USING INDEX
     *
     * @param tableId the identifier of the table
     * @return Index name linked to replica identity; never null
     * @throws SQLException if there is a problem obtaining the replica identity and index information for the given table
     */
    @VisibleForTesting
    public String readIndexOfReplicaIdentity(TableId tableId) throws SQLException {
        String statement = "with rel_index as (" +
                "select split_part(indexrelid::regclass::text, '.', 1) as index_schema, split_part(indexrelid::regclass::text, '.', 2) as index_name " +
                "from pg_catalog.pg_index " +
                "where indisreplident " +
                ") " +
                "SELECT i.index_name " +
                "FROM pg_catalog.pg_class c " +
                "    LEFT JOIN pg_catalog.pg_namespace n ON c.relnamespace=n.oid " +
                "    LEFT join rel_index i on n.nspname = i.index_schema " +
                "WHERE n.nspname=? and c.relname=?";
        String schema = tableId.schema() != null && tableId.schema().length() > 0 ? tableId.schema() : "public";
        StringBuilder indexName = new StringBuilder();
        prepareQuery(statement, stmt -> {
            stmt.setString(1, schema);
            stmt.setString(2, tableId.table());
        }, rs -> {
            if (rs.next()) {
                indexName.append(rs.getString(1));
            }
            else {
                LOGGER.warn("Cannot determine index linked to REPLICA IDENTITY for table '{}'", tableId);
            }
        });
        return indexName.toString();
    }

    /**
     * Update REPLICA IDENTITY status of a table.
     * This in turn determines how much information is available for UPDATE and DELETE operations for logical replication.
     *
     * @param tableId the identifier of the table
     * @param replicaIdentityValue Replica Identity value
     */
    public void setReplicaIdentityForTable(TableId tableId, ReplicaIdentityInfo replicaIdentityValue) {
        try {
            LOGGER.debug("Updating Replica Identity '{}'", tableId.table());
            execute(String.format("ALTER TABLE %s REPLICA IDENTITY %s;", tableId, replicaIdentityValue));
        }
        catch (SQLException e) {

            if (e.getSQLState().equals("42501")) {
                LOGGER.error("Replica identity could not be updated because of lack of privileges", e);
            }
            else {
                LOGGER.error("Unexpected error while attempting to alter Replica Identity", e);
            }
        }
    }

    /**
     * Returns the current state of the replication slot
     * @param slotName the name of the slot
     * @param pluginName the name of the plugin used for the desired slot
     * @return the {@link SlotState} or null, if no slot state is found
     * @throws SQLException
     */
    public SlotState getReplicationSlotState(String slotName, String pluginName) throws SQLException {
        ServerInfo.ReplicationSlot slot;
        try {
            slot = readReplicationSlotInfo(slotName, pluginName);
            if (slot.equals(ServerInfo.ReplicationSlot.INVALID)) {
                return null;
            }
            else {
                return slot.asSlotState();
            }
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ConnectException("Interrupted while waiting for valid replication slot info", e);
        }
    }

    /**
     * Retrieves the catalog xmin value from the replication slot.
     *
     * @param slotName the name of the slot
     * @param pluginName the name of the plugin used for the desired slot
     * @return the catalog xmin value or null if the slot state is not found
     * @throws SQLException if a database access error occurs
     */
    public Long getSlotXmin(String slotName, String pluginName) throws SQLException {
        SlotState slotState = getReplicationSlotState(slotName, pluginName);
        return slotState != null ? slotState.slotCatalogXmin() : null;
    }

    /**
     * Fetches the state of a replication stage given a slot name and plugin name
     * @param slotName the name of the slot
     * @param pluginName the name of the plugin used for the desired slot
     * @return the {@link ServerInfo.ReplicationSlot} object or a {@link ServerInfo.ReplicationSlot#INVALID} if
     *         the slot is not valid
     * @throws SQLException is thrown by the underlying JDBC
     */
    private ServerInfo.ReplicationSlot fetchReplicationSlotInfo(String slotName, String pluginName) throws SQLException {
        final String database = database();
        final ServerInfo.ReplicationSlot slot = queryForSlot(slotName, database, pluginName,
                rs -> {
                    if (rs.next()) {
                        if (isSlotInvalidated(rs)) {
                            throw new DebeziumException(String.format(
                                    "Replication slot '%s' has been invalidated by PostgreSQL and cannot be used for streaming. "
                                            + "Drop the slot and run a new snapshot to resume.",
                                    slotName));
                        }
                        boolean active = rs.getBoolean("active");
                        final Lsn confirmedFlushedLsn = parseConfirmedFlushLsn(slotName, pluginName, database, rs);
                        if (confirmedFlushedLsn == null) {
                            return null;
                        }
                        Lsn restartLsn = parseRestartLsn(slotName, pluginName, database, rs);
                        if (restartLsn == null) {
                            return null;
                        }
                        final Long xmin = rs.getLong("catalog_xmin");
                        return new ServerInfo.ReplicationSlot(active, confirmedFlushedLsn, restartLsn, xmin);
                    }
                    else {
                        LOGGER.debug("No replication slot '{}' is present for plugin '{}' and database '{}'", slotName,
                                pluginName, database);
                        return ServerInfo.ReplicationSlot.INVALID;
                    }
                });
        return slot;
    }

    private static boolean isSlotInvalidated(ResultSet rs) throws SQLException {
        // wal_status exists from PostgreSQL 13, invalidation_reason from 17; older servers have neither column
        if (hasColumn(rs, "wal_status") && "lost".equals(rs.getString("wal_status"))) {
            return true;
        }
        return hasColumn(rs, "invalidation_reason") && rs.getString("invalidation_reason") != null;
    }

    private static boolean hasColumn(ResultSet rs, String column) {
        try {
            rs.findColumn(column);
            return true;
        }
        catch (SQLException e) {
            return false;
        }
    }

    /**
     * Fetches a replication slot, repeating the query until either the slot is created or until
     * the max number of attempts has been reached
     *
     * To fetch the slot without the retries, use the {@link PostgresConnection#fetchReplicationSlotInfo} call
     * @param slotName the slot name
     * @param pluginName the name of the plugin
     * @return the {@link ServerInfo.ReplicationSlot} object or a {@link ServerInfo.ReplicationSlot#INVALID} if
     *         the slot is not valid
     * @throws SQLException is thrown by the underyling jdbc driver
     * @throws InterruptedException is thrown if we don't return an answer within the set number of retries
     */
    @VisibleForTesting
    ServerInfo.ReplicationSlot readReplicationSlotInfo(String slotName, String pluginName) throws SQLException, InterruptedException {
        final String database = database();
        final Metronome metronome = Metronome.parker(PAUSE_BETWEEN_REPLICATION_SLOT_RETRIEVAL_ATTEMPTS, Clock.SYSTEM);

        for (int attempt = 1; attempt <= MAX_ATTEMPTS_FOR_OBTAINING_REPLICATION_SLOT; attempt++) {
            final ServerInfo.ReplicationSlot slot = fetchReplicationSlotInfo(slotName, pluginName);
            if (slot != null) {
                LOGGER.info("Obtained valid replication slot {}", slot);
                return slot;
            }
            LOGGER.warn(
                    "Cannot obtain valid replication slot '{}' for plugin '{}' and database '{}' [during attempt {} out of {}, concurrent tx probably blocks taking snapshot.",
                    slotName, pluginName, database, attempt, MAX_ATTEMPTS_FOR_OBTAINING_REPLICATION_SLOT);
            metronome.pause();
        }

        throw new ConnectException("Unable to obtain valid replication slot. "
                + "Make sure there are no long-running transactions running in parallel as they may hinder the allocation of the replication slot when starting this connector");
    }

    protected ServerInfo.ReplicationSlot queryForSlot(String slotName, String database, String pluginName,
                                                      ResultSetMapper<ServerInfo.ReplicationSlot> map)
            throws SQLException {
        return prepareQueryAndMap("select * from pg_replication_slots where slot_name = ? and database = ? and plugin = ?", statement -> {
            statement.setString(1, slotName);
            statement.setString(2, database);
            statement.setString(3, pluginName);
        }, map);
    }

    /**
     * Obtains the LSN to resume streaming from. On PG 9.5 there is no confirmed_flushed_lsn yet, so restart_lsn will be
     * read instead. This may result in more records to be re-read after a restart.
     */
    private Lsn parseConfirmedFlushLsn(String slotName, String pluginName, String database, ResultSet rs) {
        Lsn confirmedFlushedLsn = null;

        try {
            confirmedFlushedLsn = tryParseLsn(slotName, pluginName, database, rs, "confirmed_flush_lsn");
            if (confirmedFlushedLsn == null) {
                LOGGER.info("Failed to obtain valid replication slot, confirmed flush lsn is null");
                if (!hasIdleTransactions()) {
                    confirmedFlushedLsn = tryFallbackToRestartLsn(slotName, pluginName, database, rs);
                }
            }
        }
        catch (SQLException e) {
            confirmedFlushedLsn = tryFallbackToRestartLsn(slotName, pluginName, database, rs);
        }

        return confirmedFlushedLsn;
    }

    private boolean hasIdleTransactions() throws SQLException {
        return queryAndMap(
                "select * from pg_stat_activity where state like 'idle in transaction' AND application_name != '" + CONNECTION_GENERAL + "' AND pid <> pg_backend_pid()",
                rs -> {
                    if (rs.next()) {
                        LOGGER.debug("Found at least one idle transaction with pid " + rs.getInt("pid") + " for application" + rs.getString("application_name"));
                        return true;
                    }
                    else {
                        return false;
                    }
                });
    }

    private Lsn tryFallbackToRestartLsn(String slotName, String pluginName, String database, ResultSet rs) {
        Lsn confirmedFlushedLsn;
        LOGGER.info("Unable to find confirmed_flushed_lsn, falling back to restart_lsn");
        try {
            confirmedFlushedLsn = tryParseLsn(slotName, pluginName, database, rs, "restart_lsn");
        }
        catch (SQLException e) {
            throw new DebeziumException("Neither confirmed_flush_lsn nor restart_lsn could be found", e);
        }
        return confirmedFlushedLsn;
    }

    private Lsn parseRestartLsn(String slotName, String pluginName, String database, ResultSet rs) {
        Lsn restartLsn = null;
        try {
            restartLsn = tryParseLsn(slotName, pluginName, database, rs, "restart_lsn");
        }
        catch (SQLException e) {
            throw new DebeziumException("restart_lsn could be found");
        }

        return restartLsn;
    }

    private Lsn tryParseLsn(String slotName, String pluginName, String database, ResultSet rs, String column) throws ConnectException, SQLException {
        Lsn lsn = null;

        String lsnStr = rs.getString(column);
        if (lsnStr == null) {
            return null;
        }
        try {
            lsn = Lsn.valueOf(lsnStr);
        }
        catch (Exception e) {
            throw new DebeziumException("Value " + column + " in the pg_replication_slots table for slot = '"
                    + slotName + "', plugin = '"
                    + pluginName + "', database = '"
                    + database + "' is not valid. This is an abnormal situation and the database status should be checked.");
        }
        if (!lsn.isValid()) {
            throw new DebeziumException("Invalid LSN returned from database");
        }
        return lsn;
    }

    /**
     * Drops a replication slot that was created on the DB
     *
     * @param slotName the name of the replication slot, may not be null
     * @return {@code true} if the slot was dropped, {@code false} otherwise
     */
    public boolean dropReplicationSlot(String slotName) {
        final int ATTEMPTS = 3;
        for (int i = 0; i < ATTEMPTS; i++) {
            try {
                execute("select pg_drop_replication_slot('" + slotName + "')");
                return true;
            }
            catch (SQLException e) {
                // slot is active
                if (PSQLState.OBJECT_IN_USE.getState().equals(e.getSQLState())) {
                    if (i < ATTEMPTS - 1) {
                        LOGGER.debug("Cannot drop replication slot '{}' because it's still in use", slotName);
                    }
                    else {
                        LOGGER.warn("Cannot drop replication slot '{}' because it's still in use", slotName);
                        return false;
                    }
                }
                else if (PSQLState.UNDEFINED_OBJECT.getState().equals(e.getSQLState())) {
                    LOGGER.debug("Replication slot {} has already been dropped", slotName);
                    return false;
                }
                else {
                    LOGGER.error("Unexpected error while attempting to drop replication slot", e);
                    return false;
                }
            }
            try {
                Metronome.parker(Duration.ofSeconds(1), Clock.system()).pause();
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        return false;
    }

    /**
     * Drops the debezium publication that was created.
     *
     * @param publicationName the publication name, may not be null
     * @return {@code true} if the publication was dropped, {@code false} otherwise
     */
    public boolean dropPublication(String publicationName) {
        try {
            LOGGER.debug("Dropping publication '{}'", publicationName);
            execute("DROP PUBLICATION " + publicationName);
            return true;
        }
        catch (SQLException e) {
            if (PSQLState.UNDEFINED_OBJECT.getState().equals(e.getSQLState())) {
                LOGGER.debug("Publication {} has already been dropped", publicationName);
            }
            else {
                LOGGER.error("Unexpected error while attempting to drop publication", e);
            }
            return false;
        }
    }

    @Override
    public synchronized void close() {
        try {
            super.close();
        }
        catch (SQLException e) {
            LOGGER.error("Unexpected error while closing Postgres connection", e);
        }
    }

    /**
     * Returns the PG id of the current active transaction
     *
     * @return a PG transaction identifier, or null if no tx is active
     * @throws SQLException if anything fails.
     */
    public Long currentTransactionId() throws SQLException {
        AtomicLong txId = new AtomicLong(0);
        int majorVersion = connection().getMetaData().getDatabaseMajorVersion();
        String txIdQuery = majorVersion >= 13 ? "select (case pg_is_in_recovery() when 't' then '0'::xid8 else pg_current_xact_id() end) AS pg_current_txid"
                : "select (case pg_is_in_recovery() when 't' then 0 else txid_current() end) AS pg_current_txid";
        query(txIdQuery, rs -> {
            if (rs.next()) {
                txId.compareAndSet(0, rs.getLong(1));
            }
        });
        long value = txId.get();
        return value > 0 ? value : null;
    }

    /**
     * Returns the current position in the server tx log.
     *
     * @return a long value, never negative
     * @throws SQLException if anything unexpected fails.
     */
    public long currentXLogLocation() throws SQLException {
        AtomicLong result = new AtomicLong(0);
        int majorVersion = connection().getMetaData().getDatabaseMajorVersion();
        query(majorVersion >= 10 ? "select (case pg_is_in_recovery() when 't' then pg_last_wal_receive_lsn() else pg_current_wal_lsn() end) AS pg_current_wal_lsn"
                : "select * from pg_current_xlog_location()", rs -> {
                    if (!rs.next()) {
                        throw new IllegalStateException("there should always be a valid xlog position");
                    }
                    result.compareAndSet(0, LogSequenceNumber.valueOf(rs.getString(1)).asLong());
                });
        return result.get();
    }

    /**
     * Returns information about the PG server to which this instance is connected.
     *
     * @return a {@link ServerInfo} instance, never {@code null}
     * @throws SQLException if anything fails
     */
    public ServerInfo serverInfo() throws SQLException {
        ServerInfo serverInfo = new ServerInfo();
        query("SELECT version(), current_user, current_database()", rs -> {
            if (rs.next()) {
                serverInfo
                        .withServer(rs.getString(1))
                        .withUsername(rs.getString(2))
                        .withDatabase(rs.getString(3));
            }
        });
        String username = serverInfo.username();
        if (username != null) {
            query("SELECT oid, rolname, rolsuper, rolinherit, rolcreaterole, rolcreatedb, rolcanlogin, rolreplication FROM pg_roles " +
                    "WHERE pg_has_role('" + username + "', oid, 'member')",
                    rs -> {
                        while (rs.next()) {
                            String roleInfo = "superuser: " + rs.getBoolean(3) + ", replication: " + rs.getBoolean(8) +
                                    ", inherit: " + rs.getBoolean(4) + ", create role: " + rs.getBoolean(5) +
                                    ", create db: " + rs.getBoolean(6) + ", can log in: " + rs.getBoolean(7);
                            String roleName = rs.getString(2);
                            serverInfo.addRole(roleName, roleInfo);
                        }
                    });
        }

        serverInfo.withMajorVersion(connection().getMetaData().getDatabaseMajorVersion());

        return serverInfo;
    }

    public Charset getDatabaseCharset() {
        try {
            return Charset.forName(connection().unwrap(BaseConnection.class).getEncoding().name());
        }
        catch (SQLException e) {
            throw new DebeziumException("Couldn't obtain encoding for database " + database(), e);
        }
    }

    public TimestampUtils getTimestampUtils() {
        try {
            return connection().unwrap(PgConnection.class).getTimestampUtils();
        }
        catch (SQLException e) {
            throw new DebeziumException("Couldn't get timestamp utils from underlying connection", e);
        }
    }

    private static void validateServerVersion(Statement statement) throws SQLException {
        DatabaseMetaData metaData = statement.getConnection().getMetaData();
        int majorVersion = metaData.getDatabaseMajorVersion();
        int minorVersion = metaData.getDatabaseMinorVersion();
        if (majorVersion < 9 || (majorVersion == 9 && minorVersion < 4)) {
            throw new SQLException("Cannot connect to a version of Postgres lower than 9.4");
        }
    }

    @Override
    protected int resolveNativeType(String typeName) {
        return getTypeRegistry().get(typeName).getRootType().getOid();
    }

    @Override
    protected int resolveJdbcType(int metadataJdbcType, int nativeType) {
        // Special care needs to be taken for columns that use user-defined domain type data types
        // where resolution of the column's JDBC type needs to be that of the root type instead of
        // the actual column to properly influence schema building and value conversion.
        return getTypeRegistry().get(nativeType).getRootType().getJdbcId();
    }

    @Override
    protected Map<TableId, List<Column>> getColumnsDetails(String catalogName, String schemaName,
                                                           String tableName, Tables.TableFilter tableFilter, Tables.ColumnNameFilter columnFilter,
                                                           DatabaseMetaData metadata,
                                                           final Set<TableId> viewIds)
            throws SQLException {
        return getColumnsDetails(catalogName, schemaName, tableName, tableFilter, columnFilter, metadata, viewIds, true);
    }

    @Override
    protected Optional<ColumnEditor> readTableColumn(ResultSet columnMetadata, TableId tableId, Tables.ColumnNameFilter columnFilter) throws SQLException {
        return doReadTableColumn(columnMetadata, tableId, columnFilter);
    }

    @Override
    protected String readTableComment(ResultSet tableMetadata) throws SQLException {
        return includeSchemaComments ? tableMetadata.getString(5) : null;
    }

    public Optional<Column> readColumnForDecoder(ResultSet columnMetadata, TableId tableId, Tables.ColumnNameFilter columnNameFilter)
            throws SQLException {
        return doReadTableColumn(columnMetadata, tableId, columnNameFilter).map(ColumnEditor::create);
    }

    private Optional<ColumnEditor> doReadTableColumn(ResultSet columnMetadata, TableId tableId, Tables.ColumnNameFilter columnFilter)
            throws SQLException {
        final String columnName = columnMetadata.getString(4);
        if (columnFilter == null || columnFilter.matches(tableId.catalog(), tableId.schema(), tableId.table(), columnName)) {
            final ColumnEditor column = Column.editor().name(columnName);
            column.type(columnMetadata.getString(6));

            // first source the length/scale from the column metadata provided by the driver
            // this may be overridden below if the column type is a user-defined domain type
            final int driverLength = columnMetadata.getInt(7);
            column.length(driverLength);
            if (columnMetadata.getObject(9) != null) {
                column.scale(columnMetadata.getInt(9));
            }

            column.optional(isNullable(columnMetadata.getInt(11)));
            if (includeSchemaComments) {
                column.comment(columnMetadata.getString(12));
            }
            column.position(columnMetadata.getInt(17));
            column.autoIncremented("YES".equalsIgnoreCase(columnMetadata.getString(23)));

            String autogenerated = null;
            try {
                autogenerated = columnMetadata.getString(24);
            }
            catch (SQLException e) {
                // ignore, some drivers don't have this index - e.g. Postgres
            }
            column.generated("YES".equalsIgnoreCase(autogenerated));

            // Lookup the column type from the TypeRegistry
            // For all types, we need to set the Native and Jdbc types by using the root-type
            String typeName = column.typeName();
            PostgresType nativeType = getTypeRegistry().get(tableId.schema(), typeName);
            column.nativeType(nativeType.getRootType().getOid());
            column.jdbcType(nativeType.getRootType().getJdbcId());

            // The JDBC driver reports a user-defined type schema-qualified (e.g. "schema"."type") when
            // its schema is not on the search_path, whereas streaming always uses the unqualified name
            // via PostgresType#getName(). Normalize to the unqualified form so snapshot and streaming
            // agree (debezium/dbz#683), but skip it when the type did not resolve so an unrecognized
            // name (e.g. from a PostgreSQL-compatible source) keeps the driver's spelling rather than
            // the UNKNOWN placeholder.
            if (typeName.contains(".") && nativeType != PostgresType.UNKNOWN) {
                column.type(nativeType.getName());
            }

            // For domain types, the postgres driver is unable to traverse a nested unbounded
            // hierarchy of types and report the right length/scale of a given type. We use
            // the TypeRegistry to accomplish this since it is capable of traversing the type
            // hierarchy upward to resolve length/scale regardless of hierarchy depth.
            if (TypeRegistry.DOMAIN_TYPE == nativeType.getJdbcId()) {
                column.length(nativeType.getDefaultLength());
                column.scale(nativeType.getDefaultScale());
            }

            // The driver reports COLUMN_SIZE as MAX_VALUE for vectors (see PostgresType#isVector);
            // recover the real dimension from the catalog instead.
            if (nativeType.isVector() && driverLength == Integer.MAX_VALUE) {
                final OptionalInt dimension = readVectorDimension(tableId, columnName);
                // Real dimension, or clear the bogus MAX_VALUE for a bare vector so no length is propagated.
                column.length(dimension.orElse(Column.UNSET_INT_VALUE));
                if (dimension.isPresent()) {
                    column.scale(0);
                }
            }

            final String defaultValueExpression = columnMetadata.getString(13);
            if (defaultValueExpression != null && getDefaultValueConverter().supportConversion(nativeType.getName())) {
                column.defaultValueExpression(defaultValueExpression);
            }

            return Optional.of(column);
        }

        return Optional.empty();
    }

    /**
     * Reads a pgvector column's dimension from {@code pg_attribute.atttypmod}, which the JDBC driver
     * cannot expose for these extension types (see {@link PostgresType#isVector()}).
     *
     * @return the dimension, or empty when the column has no dimension modifier
     */
    private OptionalInt readVectorDimension(TableId tableId, String columnName) throws SQLException {
        final String schema = tableId.schema() != null && !tableId.schema().isEmpty() ? tableId.schema() : "public";
        return prepareQueryAndMap(
                "SELECT a.atttypmod FROM pg_attribute a "
                        + "JOIN pg_class c ON a.attrelid = c.oid "
                        + "JOIN pg_namespace n ON c.relnamespace = n.oid "
                        + "WHERE n.nspname = ? AND c.relname = ? AND a.attname = ? AND a.attnum > 0 AND NOT a.attisdropped",
                statement -> {
                    statement.setString(1, schema);
                    statement.setString(2, tableId.table());
                    statement.setString(3, columnName);
                },
                rs -> {
                    if (rs.next()) {
                        final int typmod = rs.getInt(1);
                        if (typmod > 0) {
                            return OptionalInt.of(typmod);
                        }
                    }
                    return OptionalInt.empty();
                });
    }

    public PostgresDefaultValueConverter getDefaultValueConverter() {
        Objects.requireNonNull(defaultValueConverter, "Connection does not provide default value converter");
        return defaultValueConverter;
    }

    public TypeRegistry getTypeRegistry() {
        Objects.requireNonNull(typeRegistry, "Connection does not provide type registry");
        return typeRegistry;
    }

    @Override
    public Object getColumnValue(ResultSet rs, int columnIndex, Column column, Table table) throws SQLException {
        try {
            // Resolve the column's type from the relational model's OID (captured once at schema discovery) rather
            // than re-deriving it from ResultSetMetaData#getColumnTypeName on every column of every row. Postgres
            // collapses scalar domains to their base type on the wire, so this matches the ResultSetMetaData
            // resolution for everything the logic below distinguishes -- array-ness and the built-in base-type OIDs.
            final PostgresType type = getTypeRegistry().get(column.nativeType());

            LOGGER.trace("Type of incoming data is: {}", type.getOid());
            LOGGER.trace("ColumnTypeName is: {}", type.getName());
            LOGGER.trace("Type is: {}", type);

            if (type.isArrayType()) {
                return rs.getArray(columnIndex);
            }

            switch (type.getOid()) {
                case PgOid.MONEY:
                    final String sMoney = rs.getString(columnIndex);
                    return PostgresMoney.parse(sMoney);
                case PgOid.BIT:
                    return rs.getString(columnIndex);
                case PgOid.NUMERIC:
                    final String s = rs.getString(columnIndex);
                    if (s == null) {
                        return s;
                    }

                    Optional<SpecialValueDecimal> value = PostgresValueConverter.toSpecialValue(s);
                    return value.isPresent() ? value.get() : new SpecialValueDecimal(rs.getBigDecimal(columnIndex));
                case PgOid.TIME:
                    // To handle time 24:00:00 supported by TIME columns, read the column as a string.
                case PgOid.TIMETZ:
                    // In order to guarantee that we resolve TIMETZ columns with proper microsecond precision,
                    // read the column as a string instead and then re-parse inside the converter.
                    return rs.getString(columnIndex);
                case PgOid.DATE:
                    // Read as LocalDate so that the era survives. java.sql.Date carries no era, so a date
                    // stored as BC would arrive as the same day AD. LocalDate is a proleptic ISO type and
                    // never passes through java.sql.Date's Calendar.
                    final LocalDate localDate;
                    try {
                        localDate = rs.getObject(columnIndex, LocalDate.class);
                    }
                    catch (DateTimeException e) {
                        // pgjdbc validates the date against the year-of-era before applying BC, so February 29
                        // of a BC leap year (1 BC, 5 BC, ...) is rejected; the converters parse the text form correctly
                        return rs.getString(columnIndex);
                    }
                    // The driver maps infinity to LocalDate.MAX/MIN; emit the connector's own sentinels, as streaming does
                    if (LocalDate.MAX.equals(localDate)) {
                        return PostgresValueConverter.POSITIVE_INFINITY_LOCAL_DATE;
                    }
                    if (LocalDate.MIN.equals(localDate)) {
                        return PostgresValueConverter.NEGATIVE_INFINITY_LOCAL_DATE;
                    }
                    return localDate;
                case PgOid.TIMESTAMP:
                    // Read as LocalDateTime rather than java.sql.Timestamp, whose Julian-Gregorian calendar conversion
                    // corrupts dates before 1582-10-15 (PostgreSQL uses proleptic Gregorian). The driver parses the
                    // value natively, which is considerably cheaper than re-parsing its text form in the converter.
                    final LocalDateTime localDateTime;
                    try {
                        localDateTime = rs.getObject(columnIndex, LocalDateTime.class);
                    }
                    catch (DateTimeException e) {
                        // pgjdbc validates the date against the year-of-era before applying BC, so February 29
                        // of a BC leap year (1 BC, 5 BC, ...) is rejected; the converters parse the text form correctly
                        return rs.getString(columnIndex);
                    }
                    // The driver maps infinity to LocalDateTime.MAX/MIN; the converters expect the connector's own sentinels
                    if (LocalDateTime.MAX.equals(localDateTime)) {
                        return PostgresValueConverter.POSITIVE_INFINITY_LOCAL_DATE_TIME;
                    }
                    if (LocalDateTime.MIN.equals(localDateTime)) {
                        return PostgresValueConverter.NEGATIVE_INFINITY_LOCAL_DATE_TIME;
                    }
                    return localDateTime;
                case PgOid.TIMESTAMPTZ:
                    // Read as OffsetDateTime for the same reasons as TIMESTAMP; the driver normalizes it to UTC
                    final OffsetDateTime offsetDateTime;
                    try {
                        offsetDateTime = rs.getObject(columnIndex, OffsetDateTime.class);
                    }
                    catch (DateTimeException e) {
                        // Same BC leap day limitation as TIMESTAMP
                        return rs.getString(columnIndex);
                    }
                    // The driver maps infinity to OffsetDateTime.MAX/MIN; the converters expect the connector's own sentinels
                    if (OffsetDateTime.MAX.equals(offsetDateTime)) {
                        return PostgresValueConverter.POSITIVE_INFINITY_OFFSET_DATE_TIME;
                    }
                    if (OffsetDateTime.MIN.equals(offsetDateTime)) {
                        return PostgresValueConverter.NEGATIVE_INFINITY_OFFSET_DATE_TIME;
                    }
                    return offsetDateTime;
                default:
                    Object x = rs.getObject(columnIndex);
                    if (x != null) {
                        LOGGER.trace("rs getobject returns class: {}; rs getObject value is: {}", x.getClass(), x);
                    }
                    return x;
            }
        }
        catch (SQLException e) {
            // not a known type
            return super.getColumnValue(rs, columnIndex, column, table);
        }
    }

    @Override
    protected String[] supportedTableTypes() {
        return new String[]{ "VIEW", "MATERIALIZED VIEW", "TABLE", "PARTITIONED TABLE" };
    }

    @Override
    protected boolean isTableType(String tableType) {
        return "TABLE".equals(tableType) || "PARTITIONED TABLE".equals(tableType);
    }

    @Override
    protected boolean isTableUniqueIndexIncluded(String indexName, String columnName) {
        if (columnName != null) {
            return !FUNCTION_DEFAULT_PATTERN.matcher(columnName).matches()
                    && !EXPRESSION_DEFAULT_PATTERN.matcher(columnName).matches();
        }
        return false;
    }

    /**
     * Retrieves all {@code TableId}s in a given database catalog, including partitioned tables.
     *
     * @param catalogName the catalog/database name
     * @return set of all table ids for existing table objects
     * @throws SQLException if a database exception occurred
     */
    public Set<TableId> getAllTableIds(String catalogName) throws SQLException {
        return readTableNames(
                catalogName,
                null,
                null,
                new String[]{ "TABLE", "PARTITIONED TABLE" });
    }

    /**
     * The table is referenced with {@code ONLY} so that rows of tables inheriting from it are not read: those rows are
     * captured from the child tables themselves, both during snapshot and streaming. Partitioned tables are the
     * exception, as they have no storage of their own and {@code ONLY} would always return no rows.
     */
    @Override
    public String tableReferenceForDataQuery(TableId tableId) {
        final String quotedTableId = quotedTableIdString(tableId);
        return isPartitionedTable(tableId) ? quotedTableId : "ONLY " + quotedTableId;
    }

    /**
     * Determines whether the given table is a partitioned table (declarative partitioning root).
     *
     * @param tableId the table id
     * @return {@code true} if the table is partitioned, {@code false} otherwise
     */
    public boolean isPartitionedTable(TableId tableId) {
        try {
            return prepareQueryAndMap(
                    "SELECT c.relkind = 'p' FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
                            + "WHERE n.nspname = ? AND c.relname = ?",
                    statement -> {
                        statement.setString(1, tableId.schema());
                        statement.setString(2, tableId.table());
                    },
                    rs -> rs.next() && rs.getBoolean(1));
        }
        catch (SQLException e) {
            throw new DebeziumException("Failed to determine whether table " + tableId + " is partitioned", e);
        }
    }

    @Override
    public <T extends DataCollectionId> ChunkQueryBuilder<T> chunkQueryBuilder(RelationalDatabaseConnectorConfig connectorConfig) {
        // PostgreSQL definitely must use row value constructors in order to yield optimal results. See DBZ-5071.
        return new RowValueConstructorChunkQueryBuilder<>(connectorConfig, this);
    }

    @Override
    public OptionalLong readRowCountEstimate(TableId tableId) {
        // pg_class.reltuples is a planner estimate maintained by ANALYZE/autovacuum; -1 means "unknown" (never analyzed).
        final String query = "SELECT c.reltuples::bigint FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
                + "WHERE n.nspname = ? AND c.relname = ?";
        try {
            return prepareQueryAndMap(query,
                    statement -> {
                        statement.setString(1, tableId.schema());
                        statement.setString(2, tableId.table());
                    },
                    rs -> {
                        if (rs.next()) {
                            final long estimate = rs.getLong(1);
                            return estimate >= 0 ? OptionalLong.of(estimate) : OptionalLong.empty();
                        }
                        return OptionalLong.empty();
                    });
        }
        catch (SQLException e) {
            LOGGER.warn("Unable to read row count estimate for table '{}' from pg_class; incremental snapshot will fall back to an exact count", tableId, e);
            return OptionalLong.empty();
        }
    }

    @Override
    public Optional<Boolean> nullsSortLast() {
        // "By default, null values sort as if larger than any non-null value"
        // https://www.postgresql.org/docs/16/queries-order.html
        return Optional.of(true);
    }

    @Override
    public boolean reselectColumns(Table table, List<String> columns, List<String> keyColumns, List<Object> keyValues, Struct source,
                                   ResultSetConsumer resultConsumer)
            throws SQLException {
        final String query = String.format("SELECT %s FROM %s WHERE %s",
                columns.stream().map(this::quoteIdentifier).collect(Collectors.joining(",")),
                tableReferenceForDataQuery(table.id()),
                keyColumns.stream()
                        .map(key -> {
                            Column column = table.columnWithName(key);
                            String castableType = typeRegistry.get(column.nativeType()).getName();
                            return key + "=?::" + castableType;
                        })
                        .collect(Collectors.joining(" AND ")));
        return reselectColumns(query, table.id(), columns, keyValues, resultConsumer);
    }

    @Override
    public void setQueryColumnValue(PreparedStatement statement, Column column, int pos, Object value)
            throws SQLException {
        final PostgresType resolvedType = typeRegistry.get(column.nativeType());

        if (resolvedType != null && resolvedType.isEnumType()) {
            // ENUMs require explicit casting so the comparison operators can correctly work
            statement.setObject(pos, value, Types.OTHER);
        }
        else {
            super.setQueryColumnValue(statement, column, pos, value);
        }
    }

    @Override
    public TableId createTableId(String databaseName, String schemaName, String tableName) {
        return new TableId(null, schemaName, tableName);
    }

    public boolean validateLogPosition(Partition partition, OffsetContext offset, CommonConnectorConfig config) {
        if (((PostgresConnectorConfig) config).offsetSeekToSlotOnStart()) {
            return true; // skip validation if configured to seek to slot LSN on start
        }

        final Lsn storedLsn = ((PostgresOffsetContext) offset).lastCompletelyProcessedLsn();
        final String slotName = ((PostgresConnectorConfig) config).slotName();
        final String postgresPluginName = ((PostgresConnectorConfig) config).plugin().getPostgresPluginName();

        try {
            SlotState slotState = getReplicationSlotState(slotName, postgresPluginName);
            if (slotState == null) {
                return false;
            }
            LOGGER.info("Slot '{}' has restart LSN '{}'", slotName, slotState.slotRestartLsn());
            return storedLsn == null || slotState.slotRestartLsn().compareTo(storedLsn) <= 0;
        }
        catch (SQLException e) {
            throw new DebeziumException("Unable to get last available log position", e);
        }
    }

    public List<Column> getTableColumnsForDecoder(TableId tableId, Tables.ColumnNameFilter columnFilter) throws SQLException {
        try {
            final List<Column> readColumns = new ArrayList<>();

            final DatabaseMetaData databaseMetaData = connection().getMetaData();
            final String schemaNamePattern = createPatternFromName(tableId.schema(), databaseMetaData.getSearchStringEscape());
            final String tableNamePattern = createPatternFromName(tableId.table(), databaseMetaData.getSearchStringEscape());

            try (ResultSet columnMetadata = databaseMetaData.getColumns(null, schemaNamePattern, tableNamePattern, null)) {
                while (columnMetadata.next()) {
                    readColumnForDecoder(columnMetadata, tableId, columnFilter).ifPresent(readColumns::add);
                }
            }

            return readColumns;
        }
        catch (SQLException e) {
            LOGGER.error("Failed to read column metadata for '{}.{}'", tableId.schema(), tableId.table());
            throw e;
        }
    }

    public String getTableCommentForDecoder(TableId tableId) throws SQLException {
        if (!includeSchemaComments) {
            return null;
        }

        try {
            final DatabaseMetaData databaseMetaData = connection().getMetaData();
            final String schemaNamePattern = createPatternFromName(tableId.schema(), databaseMetaData.getSearchStringEscape());
            final String tableNamePattern = createPatternFromName(tableId.table(), databaseMetaData.getSearchStringEscape());

            try (ResultSet tableMetadata = databaseMetaData.getTables(null, schemaNamePattern, tableNamePattern, supportedTableTypes())) {
                while (tableMetadata.next()) {
                    if (isTableType(tableMetadata.getString(4))) {
                        return readTableComment(tableMetadata);
                    }
                }
            }
            return null;
        }
        catch (SQLException e) {
            LOGGER.error("Failed to read table comment metadata for '{}.{}'", tableId.schema(), tableId.table());
            throw e;
        }
    }

    @FunctionalInterface
    public interface PostgresValueConverterBuilder {
        PostgresValueConverter build(TypeRegistry registry);
    }
}
