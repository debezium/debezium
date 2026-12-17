/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.debezium.connector.postgresql.connection;

import static java.lang.Math.toIntExact;

import java.nio.ByteBuffer;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLWarning;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.stream.Collectors;

import org.apache.kafka.connect.errors.ConnectException;
import org.postgresql.core.BaseConnection;
import org.postgresql.core.ServerVersion;
import org.postgresql.replication.LogSequenceNumber;
import org.postgresql.replication.PGReplicationStream;
import org.postgresql.replication.fluent.logical.ChainedLogicalStreamBuilder;
import org.postgresql.util.PSQLException;
import org.postgresql.util.PSQLState;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.DebeziumException;
import io.debezium.config.CommonConnectorConfig;
import io.debezium.connector.postgresql.PostgresConnectorConfig;
import io.debezium.connector.postgresql.PostgresErrorHandler;
import io.debezium.connector.postgresql.PostgresSchema;
import io.debezium.connector.postgresql.ReplicaIdentityMapper;
import io.debezium.connector.postgresql.TypeRegistry;
import io.debezium.connector.postgresql.spi.SlotCreationResult;
import io.debezium.data.Envelope;
import io.debezium.jdbc.JdbcConfiguration;
import io.debezium.jdbc.JdbcConnection;
import io.debezium.jdbc.JdbcConnectionException;
import io.debezium.relational.RelationalTableFilters;
import io.debezium.relational.TableId;
import io.debezium.util.Clock;
import io.debezium.util.Metronome;

/**
 * Implementation of a {@link ReplicationConnection} for Postgresql. Note that replication connections in PG cannot execute
 * regular statements but only a limited number of replication-related commands.
 *
 * @author Horia Chiorean (hchiorea@redhat.com)
 */
public class PostgresReplicationConnection extends JdbcConnection implements ReplicationConnection {

    private static final String SQL_STATE_INSUFFICIENT_PRIVILEGE = "42501";

    private static final String SQL_LOCK_NOT_AVAILABLE = "55P03";

    private static final String PUBLICATION_QUERY_FAILURE_MESSAGE = "Creation of publication failed: query to create/update publication timed out, please make sure that there are no maintenance activities going on the database end.";

    private static Logger LOGGER = LoggerFactory.getLogger(PostgresReplicationConnection.class);

    private static final List<String> ALL_PUBLISHED_OPERATIONS = List.of("insert", "update", "delete", "truncate");

    private final String slotName;
    private final String publicationName;
    private final RelationalTableFilters tableFilter;
    private final PostgresConnectorConfig.AutoCreateMode publicationAutocreateMode;
    private final PostgresConnectorConfig.LogicalDecoder plugin;
    private final boolean dropSlotOnClose;
    private final boolean createFailOverSlot;
    private final PostgresConnectorConfig connectorConfig;
    private final Duration statusUpdateInterval;
    private final MessageDecoder messageDecoder;
    private final PostgresConnection jdbcConnection;
    private final TypeRegistry typeRegistry;
    private final Properties streamParams;

    private Lsn defaultStartingPos;
    private Lsn slotLatestFlushedLsn;
    private Lsn serverWalEndLsn;
    private SlotCreationResult slotCreationInfo;
    private boolean hasInitedSlot;
    private boolean hasCheckedOffsetAgainstSlot;
    private boolean offsetSlotMismatchDetected;

    private final Optional<ReplicaIdentityMapper> replicaIdentityMapper;

    /**
     * Creates a new replication connection with the given params.
     *
     * @param config                    the JDBC configuration for the connection; may not be null
     * @param slotName                  the name of the DB slot for logical replication; may not be null
     * @param publicationName           the name of the DB publication for logical replication; may not be null
     * @param tableFilter               the tables to watch of the DB publication for logical replication; may not be null
     * @param publicationAutocreateMode the mode for publication autocreation; may not be null
     * @param plugin                    decoder matching the server side plug-in used for streaming changes; may not be null
     * @param dropSlotOnClose           whether the replication slot should be dropped once the connection is closed
     * @param createFailOverSlot        whether to create a failover slot (on a PG 17+ primary node)
     * @param statusUpdateInterval      the interval at which the replication connection should periodically send status
     * @param jdbcConnection            general PostgreSQL JDBC connection
     * @param typeRegistry              registry with PostgreSQL types
     * @param streamParams              additional parameters to pass to the replication stream
     * @param schema                    the schema; must not be null
     */
    private PostgresReplicationConnection(PostgresConnectorConfig config,
                                          String slotName,
                                          String publicationName,
                                          RelationalTableFilters tableFilter,
                                          PostgresConnectorConfig.AutoCreateMode publicationAutocreateMode,
                                          PostgresConnectorConfig.LogicalDecoder plugin,
                                          boolean dropSlotOnClose,
                                          boolean createFailOverSlot,
                                          Duration statusUpdateInterval,
                                          PostgresConnection jdbcConnection,
                                          TypeRegistry typeRegistry,
                                          Properties streamParams,
                                          PostgresSchema schema) {
        super(addDefaultSettings(config.getJdbcConfig()), PostgresConnection.FACTORY, "\"", "\"");

        this.connectorConfig = config;
        this.slotName = slotName;
        this.publicationName = publicationName;
        this.tableFilter = tableFilter;
        this.publicationAutocreateMode = publicationAutocreateMode;
        this.plugin = plugin;
        this.dropSlotOnClose = dropSlotOnClose;
        this.createFailOverSlot = createFailOverSlot;
        this.statusUpdateInterval = statusUpdateInterval;
        this.messageDecoder = plugin.messageDecoder(new MessageDecoderContext(config, schema), jdbcConnection);
        this.jdbcConnection = jdbcConnection;
        this.typeRegistry = typeRegistry;
        this.streamParams = streamParams;
        this.slotCreationInfo = null;
        this.hasInitedSlot = false;
        this.replicaIdentityMapper = config.replicaIdentityMapper();
    }

    private static JdbcConfiguration addDefaultSettings(JdbcConfiguration configuration) {
        // first copy the parent's default settings...
        // then set some additional replication specific settings
        return JdbcConfiguration.adapt(PostgresConnection.addDefaultSettings(configuration, PostgresConnection.CONNECTION_STREAMING)
                .edit()
                .with("replication", "database")
                .with("preferQueryMode", "simple") // replication protocol only supports simple query mode
                .build());
    }

    private ServerInfo.ReplicationSlot getSlotInfo() throws SQLException, InterruptedException {
        try (PostgresConnection connection = new PostgresConnection(connectorConfig.getJdbcConfig(), PostgresConnection.CONNECTION_SLOT_INFO)) {
            return connection.readReplicationSlotInfo(slotName, plugin.getPostgresPluginName());
        }
    }

    /**
     * Captures the current statement_timeout value from the database.
     *
     * @param stmt the Statement to use for querying
     * @return the current statement_timeout value as an Optional<String>, empty if unable to capture
     */
    private Optional<String> captureCurrentStatementTimeout(Statement stmt) {
        try (ResultSet timeoutRs = stmt.executeQuery("SHOW statement_timeout;")) {
            if (timeoutRs.next()) {
                String timeout = timeoutRs.getString(1);
                LOGGER.debug("Captured original statement_timeout: {}", timeout);
                return Optional.of(timeout);
            }
        }
        catch (SQLException ex) {
            LOGGER.warn("Failed to capture current statement_timeout", ex);
        }
        return Optional.empty();
    }

    /**
     * Resets the statement_timeout to the specified value.
     *
     * @param stmt the Statement to use for execution
     * @param originalTimeout the timeout value to restore
     */
    private void resetStatementTimeout(Statement stmt, Optional<String> originalTimeout) {
        if (originalTimeout.isPresent()) {
            try {
                stmt.execute("SET statement_timeout = '" + originalTimeout.get() + "';");
                LOGGER.debug("Reset statement_timeout to: {}", originalTimeout.get());
            }
            catch (SQLException ex) {
                LOGGER.warn("Failed to reset statement_timeout to original value: {}", originalTimeout.get(), ex);
            }
        }
    }

    /**
     * Executes a statement with a temporary statement_timeout, automatically restoring the original timeout afterwards.
     *
     * @param stmt the Statement to use for execution
     * @param statementToExecute the SQL statement to execute
     * @throws SQLException if the execution fails
     */
    private void executeWithTimeout(Statement stmt, String statementToExecute) throws SQLException {
        Optional<String> originalTimeout = captureCurrentStatementTimeout(stmt);
        try {
            StringBuilder statements = new StringBuilder();
            statements.append("SET statement_timeout = ").append(TimeUnit.SECONDS.toMillis(connectorConfig.createSlotCommandTimeout()))
                    .append("; ");
            statements.append(statementToExecute);
            stmt.execute(statements.toString());
        }
        finally {
            resetStatementTimeout(stmt, originalTimeout);
        }
    }

    protected void initPublication() {
        if (PostgresConnectorConfig.LogicalDecoder.PGOUTPUT.equals(plugin)) {
            LOGGER.info("Initializing PgOutput logical decoder publication");
            try {
                if (isConnected() && !isValid()) {
                    reconnect();
                }
                // Unless the autocommit is disabled the SELECT publication query will stay running
                Connection conn = pgConnection();
                conn.setAutoCommit(false);

                String selectPublication = String.format("SELECT puballtables FROM pg_publication WHERE pubname = '%s'", publicationName);
                try (Statement stmt = conn.createStatement()) {
                    boolean isOnlyRead = isReadOnlyDb();
                    try (ResultSet rs = stmt.executeQuery(selectPublication)) {
                        final boolean publicationExists = rs.next();
                        if (!publicationExists) {
                            // Close eagerly as the transaction might stay running
                            LOGGER.info("Creating new publication '{}' for plugin '{}'", publicationName, plugin);
                            switch (publicationAutocreateMode) {
                                case DISABLED:
                                    throw new ConnectException("Publication autocreation is disabled, please create one and restart the connector.");
                                case ALL_TABLES:
                                    String createPublicationStmt = String.format("CREATE PUBLICATION %s FOR ALL TABLES%s;",
                                            publicationName, buildWithClause());
                                    LOGGER.info("Creating Publication with statement '{}'", createPublicationStmt);
                                    // Publication doesn't exist, create it.
                                    if (!isOnlyRead) {
                                        try {
                                            executeWithTimeout(stmt, createPublicationStmt);
                                        }
                                        catch (SQLException ex) {
                                            if (PSQLState.QUERY_CANCELED.getState().equals(ex.getSQLState()) || SQL_LOCK_NOT_AVAILABLE.equals(ex.getSQLState())) {
                                                throw new DebeziumException(PUBLICATION_QUERY_FAILURE_MESSAGE, ex);
                                            }
                                            else {
                                                throw ex;
                                            }
                                        }
                                    }
                                    else {
                                        LOGGER.info("The Postgres server in stand by mode, skip create statement execution");
                                    }
                                    break;
                                case FILTERED:
                                    if (isOnlyRead) {
                                        validatePublications(stmt);
                                    }
                                    else {
                                        createOrUpdatePublicationModeFiltered(stmt, false);
                                    }
                                    break;
                                case NO_TABLES:
                                    final String createPublicationWithNoTablesStmt = String.format("CREATE PUBLICATION %s%s;",
                                            publicationName, buildWithClause());
                                    LOGGER.info("Creating publication with statement '{}'", createPublicationWithNoTablesStmt);
                                    try {
                                        executeWithTimeout(stmt, createPublicationWithNoTablesStmt);
                                    }
                                    catch (SQLException ex) {
                                        if (PSQLState.QUERY_CANCELED.getState().equals(ex.getSQLState()) || SQL_LOCK_NOT_AVAILABLE.equals(ex.getSQLState())) {
                                            throw new DebeziumException(PUBLICATION_QUERY_FAILURE_MESSAGE, ex);
                                        }
                                        else {
                                            throw ex;
                                        }
                                    }
                                    break;
                            }
                        }
                        else {
                            switch (publicationAutocreateMode) {
                                case FILTERED:
                                    // Checking that publication can be altered
                                    boolean allTables = rs.getBoolean(1);
                                    if (allTables) {
                                        throw new DebeziumException(String.format(
                                                "A logical publication for all tables named '%s' for plugin '%s' and database '%s' " +
                                                        "is already active on the server and can not be altered. " +
                                                        "If you need to exclude some tables or include only specific subset, " +
                                                        "please recreate the publication with necessary configuration " +
                                                        "or let plugin recreate it by dropping existing publication. " +
                                                        "Otherwise please change the 'publication.autocreate.mode' property to 'all_tables'.",
                                                publicationName, plugin, database()));
                                    }
                                    else {
                                        if (isOnlyRead) {
                                            validatePublications(stmt);
                                        }
                                        else {
                                            // Only update publication if tables have changed
                                            if (isPublicationUpdateRequired(stmt)) {
                                                createOrUpdatePublicationModeFiltered(stmt, true);
                                            }
                                        }
                                    }
                                    break;
                                default:
                                    LOGGER.trace(
                                            "A logical publication named '{}' for plugin '{}' and database '{}' is already active on the server " +
                                                    "and will be used by the plugin",
                                            publicationName, plugin, database());

                            }
                        }
                    }
                    conn.commit();
                    conn.setAutoCommit(true);
                }
                catch (SQLException e) {
                    throw new JdbcConnectionException(e);
                }
            }
            catch (SQLException e) {
                throw new JdbcConnectionException(e);
            }
        }
    }

    /**
     * Determines whether the PostgreSQL database is in standby mode (read-only).
     * <p>
     * This method queries the `pg_is_in_recovery()` function to check if the database is in recovery mode.
     * Recovery mode typically occurs when the server is operating as a standby (replica) in a replication
     * setup or during crash recovery.
     * </p>
     * @return {@code true} if the database is in standby mode (read-only), {@code false} otherwise.
     * @throws SQLException if an error occurs while querying the database.
     */
    private boolean isReadOnlyDb() throws SQLException {
        AtomicBoolean isReadOnly = new AtomicBoolean();
        query("select pg_is_in_recovery()", rs -> {
            if (rs.next()) {
                isReadOnly.set(rs.getBoolean(1));
            }
        });
        return isReadOnly.get();
    }

    /**
     * Gets the list of tables currently configured in the publication.
     *
     * @param stmt the statement to use for the query
     * @return Optional containing Set of TableId objects representing tables in the publication, empty if unable to query
     */
    private Optional<Set<TableId>> getCurrentPublicationTables(Statement stmt) {
        String getPublicationTablesQuery = String.format("SELECT schemaname, tablename FROM pg_publication_tables WHERE pubname = '%s'", publicationName);

        Set<TableId> publicationTables = new HashSet<>();
        try (PreparedStatement prepStmt = stmt.getConnection().prepareStatement(getPublicationTablesQuery)) {
            try (ResultSet rs = prepStmt.executeQuery()) {
                while (rs.next()) {
                    String schemaName = rs.getString("schemaname");
                    String tableName = rs.getString("tablename");
                    TableId tableId = jdbcConnection.createTableId(connectorConfig.databaseName(), schemaName, tableName);
                    publicationTables.add(tableId);
                }
            }
        }
        catch (SQLException e) {
            LOGGER.warn("Unable to query pg_publication_tables for publication '{}'. This may be due to insufficient privileges. " +
                    "Publication will be updated to ensure synchronization. Error: {}", publicationName, e.getMessage());
            return Optional.empty();
        }
        return Optional.of(publicationTables);
    }

    /**
     * Gets the operations currently published by the publication, as set by its {@code publish} parameter.
     *
     * @param stmt the statement to use for the query
     * @return Optional containing the published operations in the order of {@link #ALL_PUBLISHED_OPERATIONS}, empty if unable to query
     */
    private Optional<List<String>> getCurrentPublishedOperations(Statement stmt) {
        final var getPublishedOperationsQuery = String.format("SELECT pubinsert, pubupdate, pubdelete, pubtruncate FROM pg_publication WHERE pubname = '%s'",
                publicationName);

        final List<String> publishedOperations = new ArrayList<>();
        try (var prepStmt = stmt.getConnection().prepareStatement(getPublishedOperationsQuery)) {
            try (var rs = prepStmt.executeQuery()) {
                if (!rs.next()) {
                    return Optional.empty();
                }
                for (final String operation : ALL_PUBLISHED_OPERATIONS) {
                    if (rs.getBoolean("pub" + operation)) {
                        publishedOperations.add(operation);
                    }
                }
            }
        }
        catch (SQLException e) {
            LOGGER.warn("Unable to query pg_publication for publication '{}'. Publication will be updated to ensure synchronization. Error: {}",
                    publicationName, e.getMessage());
            return Optional.empty();
        }
        return Optional.of(publishedOperations);
    }

    /**
     * Checks if the operations published by the publication match the operations that are not skipped
     * by the {@code skipped.operations} configuration.
     *
     * @param stmt the statement to use for database queries
     * @return true if the {@code publish} parameter of the publication needs to be updated, false otherwise
     */
    private boolean isPublishedOperationsUpdateRequired(Statement stmt) {
        final var currentPublishedOperations = getCurrentPublishedOperations(stmt);
        if (currentPublishedOperations.isEmpty()) {
            LOGGER.info("Unable to determine operations published by '{}', will update publication to ensure synchronization", publicationName);
            return true;
        }

        // Both lists are in the order of ALL_PUBLISHED_OPERATIONS
        final var desiredPublishedOperations = getPublishedOperations();
        if (currentPublishedOperations.get().equals(desiredPublishedOperations)) {
            return false;
        }

        LOGGER.info("Publication '{}' has to be updated. Published operations: {}, desired published operations: {}",
                publicationName, currentPublishedOperations.get(), desiredPublishedOperations);
        return true;
    }

    /**
     * Checks if the current publication tables match the desired captured tables and if the operations
     * published by the publication match the {@code skipped.operations} configuration.
     *
     * @param stmt the statement to use for database queries
     * @return true if the publication needs to be updated, false otherwise
     * @throws SQLException if database queries fail
     */
    public boolean isPublicationUpdateRequired(Statement stmt) throws SQLException {
        Optional<Set<TableId>> currentPublicationTables = getCurrentPublicationTables(stmt);

        // If we couldn't query the current publication tables (e.g., due to insufficient privileges),
        // we should update the publication to ensure synchronization
        if (currentPublicationTables.isEmpty()) {
            LOGGER.info("Unable to determine current publication tables for '{}', will update publication to ensure synchronization", publicationName);
            return true;
        }

        Set<TableId> desiredTables;
        try {
            desiredTables = determineCapturedTables();
        }
        catch (Exception e) {
            throw new SQLException("Failed to determine captured tables", e);
        }

        if (desiredTables.isEmpty()) {
            LOGGER.warn("No table filters found for filtered publication {}", publicationName);
            return false;
        }

        Set<TableId> currentTables = currentPublicationTables.get();
        if (currentTables.equals(desiredTables)) {
            if (isPublishedOperationsUpdateRequired(stmt)) {
                return true;
            }
            LOGGER.info("Publication '{}' is already up to date with desired tables and published operations", publicationName);
            return false;
        }

        Set<TableId> toAdd = new HashSet<>(desiredTables);
        toAdd.removeAll(currentTables);
        Set<TableId> toRemove = new HashSet<>(currentTables);
        toRemove.removeAll(desiredTables);

        LOGGER.info("Publication '{}' has to be updated. Tables to add: {}, Tables to remove: {}",
                publicationName, toAdd, toRemove);
        return true;
    }

    private void validatePublications(Statement stmt) throws SQLException {
        String validatePublication = "SELECT schemaname, tablename FROM pg_catalog.pg_publication_tables WHERE pubname=? ";
        Set<TableId> tablesToCapture = null;
        try {
            tablesToCapture = determineCapturedTables();
            if (tablesToCapture.isEmpty()) {
                throw new SQLException(String.format("No table filters found for filtered publication %s", publicationName));
            }
        }
        catch (Exception e) {
            throw new SQLException("Failed to determine captured tables", e);
        }

        final Set<String> tableNames = tablesToCapture.stream().map(entity -> entity.schema() + "." + entity.table()).collect(Collectors.toSet());
        final Set<String> dbTableNamesHashSet = new HashSet<>();
        try (PreparedStatement prepStmt = stmt.getConnection().prepareStatement(validatePublication)) {
            prepStmt.setString(1, publicationName);
            ResultSet rs = prepStmt.executeQuery();
            while (rs.next()) {
                final var tableName = String.format("%s.%s", rs.getString(1), rs.getString(2));
                dbTableNamesHashSet.add(tableName);
            }
        }

        if (dbTableNamesHashSet.equals(tableNames)) {
            throw new SQLException("Database replication is not up to date");
        }
    }

    private boolean hasSkippedOperations() {
        return connectorConfig.getConfig().hasKey(CommonConnectorConfig.SKIPPED_OPERATIONS) && !connectorConfig.getSkippedOperations().isEmpty();
    }

    /**
     * Gets the operations the publication should publish: all operations, which is the PostgreSQL default,
     * except the ones explicitly skipped by the {@code skipped.operations} configuration.
     */
    private List<String> getPublishedOperations() {
        if (!hasSkippedOperations()) {
            return ALL_PUBLISHED_OPERATIONS;
        }
        Set<Envelope.Operation> skipped = connectorConfig.getSkippedOperations();
        List<String> ops = new ArrayList<>();
        if (!skipped.contains(Envelope.Operation.CREATE)) {
            ops.add("insert");
        }
        if (!skipped.contains(Envelope.Operation.UPDATE)) {
            ops.add("update");
        }
        if (!skipped.contains(Envelope.Operation.DELETE)) {
            ops.add("delete");
        }
        if (!skipped.contains(Envelope.Operation.TRUNCATE)) {
            ops.add("truncate");
        }
        return ops;
    }

    private String buildPublishOptionValue() {
        return hasSkippedOperations() ? String.join(",", getPublishedOperations()) : null;
    }

    private String buildWithClause() {
        List<String> options = new ArrayList<>();
        if (connectorConfig.isPublishViaPartitionRoot()) {
            options.add("publish_via_partition_root = true");
        }
        String publishValue = buildPublishOptionValue();
        if (publishValue != null) {
            options.add(String.format("publish = '%s'", publishValue));
        }
        return options.isEmpty() ? "" : " WITH (" + String.join(", ", options) + ")";
    }

    private String buildAlterPublishStatement() {
        // ALTER PUBLICATION has no WITH clause; publication parameters are changed by a separate SET (...) statement.
        // The publish parameter is always set, so that removing skipped operations resets it to all operations.
        return String.format(" ALTER PUBLICATION %s SET (publish = '%s');", publicationName, String.join(",", getPublishedOperations()));
    }

    private void createOrUpdatePublicationModeFiltered(Statement stmt, boolean isUpdate) {
        String tableFilterString = null;
        String createOrUpdatePublicationStmt;
        try {
            Set<TableId> tablesToCapture = determineCapturedTables();
            tableFilterString = tablesToCapture.stream().map(TableId::toDoubleQuotedString).collect(Collectors.joining(", "));
            if (tableFilterString.isEmpty()) {
                throw new DebeziumException(String.format("No table filters found for filtered publication %s", publicationName));
            }
            if (isUpdate) {
                createOrUpdatePublicationStmt = String.format("ALTER PUBLICATION %s SET TABLE %s;%s",
                        publicationName, tableFilterString, buildAlterPublishStatement());
            }
            else {
                createOrUpdatePublicationStmt = String.format("CREATE PUBLICATION %s FOR TABLE %s%s;",
                        publicationName, tableFilterString, buildWithClause());
            }
            LOGGER.info(isUpdate ? "Updating Publication with statement '{}'" : "Creating Publication with statement '{}'", createOrUpdatePublicationStmt);
            try {
                executeWithTimeout(stmt, createOrUpdatePublicationStmt);
            }
            catch (SQLException ex) {
                if (PSQLState.QUERY_CANCELED.getState().equals(ex.getSQLState()) || SQL_LOCK_NOT_AVAILABLE.equals(ex.getSQLState())) {
                    throw new DebeziumException(PUBLICATION_QUERY_FAILURE_MESSAGE, ex);
                }
                else {
                    throw ex;
                }
            }
        }
        catch (Exception e) {
            throw new ConnectException(String.format("Unable to %s filtered publication %s for %s", isUpdate ? "update" : "create", publicationName, tableFilterString),
                    e);
        }
    }

    /**
     * Check all tables captured by the connector, contained in {@link Set<TableId>} from {@link PostgresReplicationConnection#determineCapturedTables()}.
     * Updating Replica Identity in PostgreSQL database based on {@link PostgresConnectorConfig#REPLICA_IDENTITY_AUTOSET_VALUES} configuration parameter
     * for each {@link TableId}
     *
     * @throws Exception
     */
    private void initReplicaIdentity() {

        if (this.replicaIdentityMapper.isPresent()) {
            LOGGER.info("Updating Replica Identity");
            Set<TableId> tablesCaptured;
            try {
                tablesCaptured = determineCapturedTables();
            }
            catch (Exception e) {
                throw new DebeziumException("Unable to get Captured tables", e);
            }
            tablesCaptured.forEach(tableId -> {
                try {
                    Optional<ReplicaIdentityInfo> newReplicaIdentity = this.replicaIdentityMapper
                            .get()
                            .findReplicaIdentity(tableId);

                    if (newReplicaIdentity.isPresent()) {
                        ReplicaIdentityInfo currentReplicaIdentity = null;
                        try {
                            currentReplicaIdentity = jdbcConnection.readReplicaIdentityInfo(tableId);
                            if (currentReplicaIdentity.getReplicaIdentity() == ReplicaIdentityInfo.ReplicaIdentity.INDEX) {
                                currentReplicaIdentity.setIndexName(jdbcConnection.readIndexOfReplicaIdentity(tableId));
                            }
                        }
                        catch (SQLException e) {
                            LOGGER.error("Cannot determine REPLICA IDENTITY information for table {}", tableId);
                        }
                        if (currentReplicaIdentity != null
                                && !currentReplicaIdentity.toString().equals(newReplicaIdentity.get().toString())) {
                            jdbcConnection.setReplicaIdentityForTable(tableId, newReplicaIdentity.get());
                            LOGGER.info("Replica identity set to {} for table '{}'",
                                    newReplicaIdentity.get(), tableId);
                        }
                        else {
                            LOGGER.info("Replica identity for table '{}' is already {}",
                                    tableId, currentReplicaIdentity);
                        }
                    }
                    else {
                        LOGGER.debug(
                                "Replica identity for table '{}' will not be updated because Replica Identity is not defined on REPLICA_IDENTITY_AUTOSET_VALUES property",
                                tableId);
                    }
                }
                catch (Exception e) {
                    LOGGER.error("Unable to update Replica Identity for table {}", tableId, e);
                }
            });
        }
    }

    private Set<TableId> determineCapturedTables() throws Exception {
        Set<TableId> allTableIds = jdbcConnection.getAllTableIds(connectorConfig.databaseName());

        Set<TableId> capturedTables = new HashSet<>();

        for (TableId tableId : allTableIds) {
            if (tableFilter.dataCollectionFilter().isIncluded(tableId)) {
                LOGGER.trace("Adding table {} to the list of captured tables", tableId);
                capturedTables.add(tableId);
            }
            else {
                LOGGER.trace("Ignoring table {} as it's not included in the filter configuration", tableId);
            }
        }

        return capturedTables
                .stream()
                .sorted()
                .collect(Collectors.toCollection(LinkedHashSet::new));
    }

    protected void initReplicationSlot() throws SQLException, InterruptedException {
        ServerInfo.ReplicationSlot slotInfo = getSlotInfo();

        boolean shouldCreateSlot = ServerInfo.ReplicationSlot.INVALID == slotInfo;
        try {
            // there's no info for this plugin and slot so create a new slot
            if (shouldCreateSlot) {
                this.createReplicationSlot();
            }

            // replication connection does not support parsing of SQL statements so we need to create
            // the connection without executing on connect statements - see JDBC opt preferQueryMode=simple
            pgConnection();
            final String identifySystemStatement = "IDENTIFY_SYSTEM";
            LOGGER.debug("running '{}' to validate replication connection", identifySystemStatement);
            final Lsn xlogStart = queryAndMap(identifySystemStatement, rs -> {
                if (!rs.next()) {
                    throw new IllegalStateException("The DB connection is not a valid replication connection");
                }
                String xlogpos = rs.getString("xlogpos");
                LOGGER.debug("received latest xlogpos '{}'", xlogpos);
                return Lsn.valueOf(xlogpos);
            });
            this.serverWalEndLsn = xlogStart;

            if (slotCreationInfo != null) {
                this.defaultStartingPos = slotCreationInfo.startLsn();
            }
            else if (shouldCreateSlot || !slotInfo.hasValidFlushedLsn()) {
                // this is a new slot or we weren't able to read a valid flush LSN pos, so we always start from the xlog pos that was reported
                this.defaultStartingPos = xlogStart;
            }
            else {
                Lsn latestFlushedLsn = slotInfo.latestFlushedLsn();
                this.slotLatestFlushedLsn = latestFlushedLsn;
                this.defaultStartingPos = latestFlushedLsn.compareTo(xlogStart) < 0 ? latestFlushedLsn : xlogStart;
                if (LOGGER.isDebugEnabled()) {
                    LOGGER.debug("found previous flushed LSN '{}'", latestFlushedLsn);
                }
            }
            hasInitedSlot = true;
        }
        catch (SQLException e) {
            throw new JdbcConnectionException(e);
        }
    }

    // Temporary replication slots is a new feature of PostgreSQL 10
    private boolean useTemporarySlot() throws SQLException {
        // Temporary replication slots cannot be used due to connection restart
        // when finding WAL position
        // return dropSlotOnClose && pgConnection().haveMinimumServerVersion(ServerVersion.v10);
        return false;
    }

    /**
     * Creating failover slots when a) enabled, b) on PG >= 17, and c) connecting to a primary.
     */
    private boolean useFailOverSlot() throws SQLException {
        if (!createFailOverSlot) {
            return false;
        }

        if (!pgConnection().haveMinimumServerVersion(ServerVersion.from("17"))) {
            LOGGER.debug("Can't create a failover slot on Postgres before version 17. Continuing to create a non-failover slot");
            return false;
        }

        boolean isPrimary = !isReadOnlyDb();

        if (!isPrimary) {
            LOGGER.debug("Can't create a failover on a replica server. Continuing to create a non-failover slot");
        }

        return isPrimary;
    }

    /**
     * creating a replication connection and starting to stream involves a few steps:
     * 1. we create the connection and ensure that
     * a. the slot exists
     * b. the slot isn't currently being used
     * 2. we query to get our potential start position in the slot (lsn)
     * 3. we try and start streaming, depending on our options
     * this may fail, which can result in the connection being killed and we need to start
     * the process over if we are using a temporary slot
     * 4. actually start the streamer
     * <p>
     * This method takes care of all of these and this method queries for a default starting position
     * If you know where you are starting from you should call {@link #startStreaming(Lsn, WalPositionLocator)}, this method
     * delegates to that method
     *
     * @return
     * @throws SQLException
     * @throws InterruptedException
     */
    @Override
    public ReplicationStream startStreaming(WalPositionLocator walPosition) throws SQLException, InterruptedException {
        return startStreaming(null, walPosition);
    }

    @Override
    public ReplicationStream startStreaming(Lsn offset, WalPositionLocator walPosition) throws SQLException, InterruptedException {
        initConnection();

        connect();

        if (!hasCheckedOffsetAgainstSlot) {
            hasCheckedOffsetAgainstSlot = true;
            warnIfOffsetMismatchesSlot(offset);
        }

        if (shouldIgnoreExistingOffsetPosition(offset)) {
            offset = defaultStartingPos;
        }
        Lsn lsn = offset;
        if (LOGGER.isDebugEnabled()) {
            LOGGER.debug("starting streaming from LSN '{}'", lsn);
        }

        final int maxRetries = connectorConfig.maxRetries();
        final Duration delay = connectorConfig.retryDelay();
        int tryCount = 0;
        final boolean isReplicationSlotBehindOffsetStore = offset.compareTo(defaultStartingPos) > 0;
        while (true) {
            try {
                if (connectorConfig.slotSeekToKnownOffsetOnStart() && isReplicationSlotBehindOffsetStore) {
                    advanceReplicationSlot(walPosition);
                }
                return createReplicationStream(lsn, walPosition);
            }
            catch (Exception e) {
                // dbz#2430: neither an invalidated slot nor a permanent error can succeed on retry, so fail fast
                if (PostgresErrorHandler.isPrerequisiteStateError(e)) {
                    throw new DebeziumException(String.format("Cannot start streaming from replication slot '%s' because prerequisite state is not met: %s",
                            slotName, e.getMessage()), e);
                }
                if (PostgresErrorHandler.isPermanentError(e)) {
                    throw new DebeziumException("Failed to start replication stream due to a non-retriable error", e);
                }

                String message = "Failed to start replication stream at " + lsn;
                if (++tryCount > maxRetries) {
                    if (e.getMessage().matches(".*replication slot .* is active.*")) {
                        message += "; when setting up multiple connectors for the same database host, please make sure to use a distinct replication slot name for each.";
                    }
                    throw new DebeziumException(message, e);
                }
                else {
                    LOGGER.warn(message + ", waiting for {} ms and retrying, attempt number {} over {}", delay.toMillis(), tryCount, maxRetries, e);
                    final Metronome metronome = Metronome.sleeper(delay, Clock.SYSTEM);
                    metronome.pause();
                }
            }
        }
    }

    private void warnIfOffsetMismatchesSlot(Lsn offset) {
        if (offset == null || !offset.isValid()) {
            return;
        }
        // With driver keepalive flushing, the slot routinely moves past the stored offset while the connector
        // is idle without any change being skipped, so a slot ahead of the offset is not a mismatch there.
        if (slotLatestFlushedLsn != null && slotLatestFlushedLsn.isValid() && slotLatestFlushedLsn.compareTo(offset) > 0
                && !connectorConfig.offsetSeekToSlotOnStart()
                && connectorConfig.getLsnFlushMode() != PostgresConnectorConfig.LsnFlushMode.CONNECTOR_AND_DRIVER) {
            offsetSlotMismatchDetected = true;
            LOGGER.warn("The replication slot '{}' has confirmed flushed LSN '{}', which is past the stored offset LSN '{}'. "
                    + "Changes between these positions will not be streamed again, and the search for the WAL resume position may wait "
                    + "until the next transaction is written to the WAL. Review the '{}' setting if the slot should be trusted.",
                    slotName, slotLatestFlushedLsn, offset, PostgresConnectorConfig.OFFSET_SLOT_MISMATCH_STRATEGY.name());
        }
        if (serverWalEndLsn != null && serverWalEndLsn.isValid() && offset.compareTo(serverWalEndLsn) > 0) {
            offsetSlotMismatchDetected = true;
            LOGGER.warn("The stored offset LSN '{}' is past the current WAL position '{}' of the server. "
                    + "The database or the replication slot '{}' may have been restored or recreated. "
                    + "Streaming will not resume until the server's WAL position passes the stored offset LSN. Review the '{}' setting.",
                    offset, serverWalEndLsn, slotName, PostgresConnectorConfig.OFFSET_SLOT_MISMATCH_STRATEGY.name());
        }
    }

    @Override
    public boolean isOffsetSlotMismatchDetected() {
        return offsetSlotMismatchDetected;
    }

    private boolean shouldIgnoreExistingOffsetPosition(Lsn offset) {
        return offset == null || !offset.isValid() ||
                (offset.compareTo(defaultStartingPos) < 0 && connectorConfig.offsetSeekToSlotOnStart());
    }

    protected void advanceReplicationSlot(WalPositionLocator walPosition) throws SQLException {
        Lsn lsn = walPosition.getLastCommitStoredLsn() != null ? walPosition.getLastCommitStoredLsn() : walPosition.getLastEventStoredLsn();
        if (lsn == null || !connectorConfig.isFlushLsnOnSource()) {
            return;
        }
        try (Statement stmt = pgConnection().createStatement()) {
            String seekCommand = String.format(
                    "SELECT pg_replication_slot_advance('%s', '%s')",
                    slotName,
                    lsn.asString());
            LOGGER.info("Seeking to {} on the replication slot with command {}", lsn, seekCommand);
            stmt.execute(seekCommand);
        }
        catch (PSQLException e) {
            if (e.getMessage().matches("ERROR: function pg_replication_slot_advance.*does not exist(.|\\n)*")
                    || PSQLState.UNDEFINED_FUNCTION.getState().equals(e.getSQLState())) {
                LOGGER.info("Postgres server doesn't support the command pg_replication_slot_advance(). Not seeking to last known offset.");
            }
            else if (e.getMessage().matches("ERROR: must be superuser or replication role to use replication slots(.|\\n)*")
                    || SQL_STATE_INSUFFICIENT_PRIVILEGE.equals(e.getSQLState())) {
                LOGGER.warn(
                        "Unable to use pg_replication_slot_advance() function. The Postgres server is likely on an old RDS version or privileges are not correctly set",
                        e);
            }
            else if (e.getMessage().matches("ERROR: cannot advance replication slot to.*")
                    || PSQLState.OBJECT_NOT_IN_STATE.getState().equals(e.getSQLState())) {
                switch (connectorConfig.getEventProcessingFailureHandlingMode()) {
                    case FAIL:
                        throw new DebeziumException(
                                String.format("Cannot seek to the last known offset '%s' on replication slot '%s'. Error from server: %s", lsn.asString(), slotName,
                                        e.getMessage()));
                    case WARN:
                        LOGGER.warn("Cannot seek to the last known offset '{}' on replication slot '{}'. Error from server: '{}'", lsn.asString(), slotName,
                                e.getMessage(), e);
                        break;
                    case SKIP:
                    case IGNORE:
                        LOGGER.debug("Cannot seek to the last known offset '{}' on replication slot '{}'. Error from server: '{}'", lsn.asString(), slotName,
                                e.getMessage(), e);
                        break;
                }
            }
            else {
                switch (connectorConfig.getEventProcessingFailureHandlingMode()) {
                    case FAIL:
                        throw new DebeziumException(e);
                    case WARN:
                        LOGGER.warn("Unexpected error while trying to seek LSN", e);
                        break;
                    case SKIP:
                    case IGNORE:
                        LOGGER.debug("Unexpected error while trying to seek LSN", e);
                        break;
                }
            }
        }
    }

    @Override
    public void initConnection() throws SQLException, InterruptedException {
        // See https://www.postgresql.org/docs/current/logical-replication-quick-setup.html
        // For pgoutput specifically, the publication must be created before the slot.
        initPublication();

        initReplicaIdentity();

        if (!hasInitedSlot) {
            initReplicationSlot();
        }
    }

    @Override
    public Optional<SlotCreationResult> createReplicationSlot() throws SQLException {
        // note that some of these options are only supported in Postgres 9.4+, additionally
        // the options are not yet exported by the jdbc api wrapper, therefore, we just do
        // this ourselves but eventually this should be moved back to the jdbc API
        // see https://github.com/pgjdbc/pgjdbc/issues/1305

        LOGGER.debug("Creating new replication slot '{}' for plugin '{}'", slotName, plugin);
        String tempPart = "";
        // Exported snapshots are supported in Postgres 9.4+
        boolean canExportSnapshot = pgConnection().haveMinimumServerVersion(ServerVersion.v9_4);
        if ((dropSlotOnClose) && !canExportSnapshot) {
            LOGGER.warn("A slot marked as temporary or with an exported snapshot was created, " +
                    "but not on a supported version of Postgres, ignoring!");
        }
        if (useTemporarySlot()) {
            tempPart = "TEMPORARY";
        }

        String failOverPart = "";
        if (useFailOverSlot()) {
            // Braces need to around the entire set of options, should we have to add
            // others later on; see here for the syntax:
            // https://www.postgresql.org/docs/current/protocol-replication.html#PROTOCOL-REPLICATION-CREATE-REPLICATION-SLOT
            failOverPart = "( FAILOVER )";
        }

        // See https://www.postgresql.org/docs/current/logical-replication-quick-setup.html
        // For pgoutput specifically, the publication must be created prior to the slot.
        initPublication();

        try (Statement stmt = pgConnection().createStatement()) {
            stmt.setQueryTimeout(toIntExact(connectorConfig.createSlotCommandTimeout()));
            String createCommand = String.format(
                    "CREATE_REPLICATION_SLOT \"%s\" %s LOGICAL %s %s",
                    slotName,
                    tempPart,
                    plugin.getPostgresPluginName(),
                    failOverPart);
            LOGGER.info("Creating replication slot with command {}", createCommand);

            final int maxRetries = connectorConfig.maxRetries();
            final Duration delay = connectorConfig.retryDelay();
            int tryCount = 0;
            while (true) {
                try {
                    stmt.execute(createCommand);
                    break;
                }
                catch (SQLException ex) {
                    // intercept the statement timeout error (due to query_canceled or lock_not_available) and retry
                    // ref: https://www.postgresql.org/docs/current/errcodes-appendix.html
                    if (ex.getSQLState().equals("57014") || ex.getSQLState().equals("55P03")) {
                        String message = "Creation of replication slot failed; " +
                                "query to create replication slot timed out, please make sure that there are no long running queries on the database.";
                        if (++tryCount > maxRetries) {
                            throw new DebeziumException(message, ex);
                        }
                        else {
                            LOGGER.warn("{} Waiting for {} and retrying, attempt number {} over {}", message, delay, tryCount, maxRetries, ex);
                            final Metronome metronome = Metronome.parker(delay, Clock.SYSTEM);
                            try {
                                metronome.pause();
                            }
                            catch (InterruptedException e) {
                                LOGGER.warn("Slot creation retry sleep interrupted by exception: {}", e.getMessage());
                                Thread.currentThread().interrupt();
                            }
                        }
                    }
                    else {
                        throw ex;
                    }
                }
            }
            // when we are in Postgres 9.4+, we can parse the slot creation info,
            // otherwise, it returns nothing
            if (canExportSnapshot) {
                this.slotCreationInfo = parseSlotCreation(stmt.getResultSet());
            }

            return Optional.ofNullable(slotCreationInfo);
        }
    }

    protected BaseConnection pgConnection() throws SQLException {
        return connection(false).unwrap(BaseConnection.class);
    }

    private SlotCreationResult parseSlotCreation(ResultSet rs) {
        try {
            if (rs.next()) {
                String slotName = rs.getString("slot_name");
                String startPoint = rs.getString("consistent_point");
                String snapName = rs.getString("snapshot_name");
                String pluginName = rs.getString("output_plugin");

                return new SlotCreationResult(slotName, startPoint, snapName, pluginName);
            }
            else {
                throw new ConnectException("No replication slot found");
            }
        }
        catch (SQLException ex) {
            throw new ConnectException("Unable to parse create_replication_slot response", ex);
        }
    }

    private ReplicationStream createReplicationStream(final Lsn startLsn, WalPositionLocator walPosition) throws SQLException, InterruptedException {
        PGReplicationStream s;

        try {
            try {
                s = startPgReplicationStream(startLsn, messageDecoder::defaultOptions);
            }
            catch (PSQLException e) {
                LOGGER.debug("Could not register for streaming, retrying without optional options", e);

                // re-init the slot after a failed start of slot, as this
                // may have closed the slot
                if (useTemporarySlot()) {
                    initReplicationSlot();
                }

                s = startPgReplicationStream(startLsn, messageDecoder::defaultOptions);
            }
        }
        catch (PSQLException e) {
            if (e.getMessage().matches("(?s)ERROR: requested WAL segment .* has already been removed.*")) {
                LOGGER.error("Cannot rewind to last processed WAL position", e);
                throw new ConnectException(
                        "The offset to start reading from has been removed from the database write-ahead log. Create a new snapshot and consider setting of PostgreSQL parameter wal_keep_segments = 0.");
            }
            else {
                throw e;
            }
        }

        final PGReplicationStream stream = s;

        return new ReplicationStream() {

            private static final int CHECK_WARNINGS_AFTER_COUNT = 100;
            private int warningCheckCounter = CHECK_WARNINGS_AFTER_COUNT;
            private ExecutorService keepAliveExecutor = null;
            private AtomicBoolean keepAliveRunning;
            private final Metronome metronome = Metronome.sleeper(statusUpdateInterval, Clock.SYSTEM);

            // make sure this is volatile since multiple threads may be interested in this value
            private volatile Lsn lastReceivedLsn;

            @Override
            public void read(ReplicationMessageProcessor processor) throws SQLException, InterruptedException {
                processWarnings(false);
                ByteBuffer read = stream.read();
                final Lsn lastReceiveLsn = Lsn.valueOf(stream.getLastReceiveLSN());
                LOGGER.trace("Streaming requested from LSN {}, received LSN {}", startLsn, lastReceiveLsn);
                if (messageDecoder.shouldMessageBeSkipped(read, lastReceiveLsn, startLsn, walPosition)) {
                    return;
                }
                deserializeMessages(read, processor);
            }

            @Override
            public boolean readPending(ReplicationMessageProcessor processor) throws SQLException, InterruptedException {
                processWarnings(false);
                ByteBuffer read = stream.readPending();
                final Lsn lastReceiveLsn = Lsn.valueOf(stream.getLastReceiveLSN());
                LOGGER.trace("Streaming requested from LSN {}, received LSN {}", startLsn, lastReceiveLsn);

                if (read == null) {
                    return false;
                }

                if (messageDecoder.shouldMessageBeSkipped(read, lastReceiveLsn, startLsn, walPosition)) {
                    return true;
                }

                deserializeMessages(read, processor);

                return true;
            }

            private void deserializeMessages(ByteBuffer buffer, ReplicationMessageProcessor processor) throws SQLException, InterruptedException {
                lastReceivedLsn = Lsn.valueOf(stream.getLastReceiveLSN());
                LOGGER.trace("Received message at LSN {}", lastReceivedLsn);
                messageDecoder.processMessage(buffer, processor, typeRegistry);
            }

            @Override
            public void close() throws SQLException {
                processWarnings(true);
                stream.close();
            }

            @Override
            public void flushLsn(Lsn lsn) throws SQLException {
                if (connectorConfig.isFlushLsnOnSource()) {
                    doFlushLsn(lsn);
                }
            }

            private void doFlushLsn(Lsn lsn) throws SQLException {
                LogSequenceNumber newLsn = lsn.asLogSequenceNumber();
                if (stream.getLastFlushedLSN().compareTo(newLsn) < 0) {
                    stream.setFlushedLSN(newLsn);
                }
                if (stream.getLastAppliedLSN().compareTo(newLsn) < 0) {
                    stream.setAppliedLSN(newLsn);
                }
                stream.forceUpdateStatus(); // Force update regardless as this acts as a keep-alive mechanism
            }

            @Override
            public Lsn lastReceivedLsn() {
                return lastReceivedLsn;
            }

            @Override
            public void startKeepAlive(ExecutorService service) {
                if (keepAliveExecutor == null) {
                    keepAliveExecutor = service;
                    keepAliveRunning = new AtomicBoolean(true);
                    keepAliveExecutor.submit(() -> {
                        while (keepAliveRunning.get()) {
                            try {
                                LOGGER.trace("Forcing status update with replication stream");
                                stream.forceUpdateStatus();
                                metronome.pause();
                            }
                            catch (InterruptedException ie) {
                                LOGGER.debug("Keep-alive thread interrupted, shutting down");
                                Thread.currentThread().interrupt();
                                return;
                            }
                            catch (Exception exp) {
                                // Immediately log the error. Don't rethrow the exception, because it will
                                // never be seen (or be seen in a timely manner).
                                LOGGER.error("Unexpected exception while performing keepalive status update on the replication stream", exp);
                                return;
                            }
                        }
                    });
                }
            }

            @Override
            public void stopKeepAlive() {
                if (keepAliveExecutor != null) {
                    keepAliveRunning.set(false);
                    keepAliveExecutor.shutdownNow();
                    keepAliveExecutor = null;
                }
            }

            private void processWarnings(final boolean forced) throws SQLException {
                if (--warningCheckCounter == 0 || forced) {
                    warningCheckCounter = CHECK_WARNINGS_AFTER_COUNT;
                    for (SQLWarning w = connection().getWarnings(); w != null; w = w.getNextWarning()) {
                        LOGGER.debug("Server-side message: '{}', state = {}, code = {}",
                                w.getMessage(), w.getSQLState(), w.getErrorCode());
                    }
                    connection().clearWarnings();
                }
            }

            @Override
            public Lsn startLsn() {
                return startLsn;
            }
        };
    }

    private PGReplicationStream startPgReplicationStream(final Lsn lsn,
                                                         BiFunction<ChainedLogicalStreamBuilder, Function<Integer, Boolean>, ChainedLogicalStreamBuilder> configurator)
            throws SQLException {
        assert lsn != null;

        boolean enableDriverKeepaliveFlush = (connectorConfig.getLsnFlushMode() == PostgresConnectorConfig.LsnFlushMode.CONNECTOR_AND_DRIVER);
        LOGGER.info("Starting replication stream from LSN {} with automaticFlush={} (mode={})", lsn, enableDriverKeepaliveFlush, connectorConfig.getLsnFlushMode());

        ChainedLogicalStreamBuilder streamBuilder = pgConnection()
                .getReplicationAPI()
                .replicationStream()
                .logical()
                .withSlotName("\"" + slotName + "\"")
                .withStartPosition(lsn.asLogSequenceNumber())
                .withAutomaticFlush(enableDriverKeepaliveFlush)
                .withSlotOptions(streamParams);
        streamBuilder = configurator.apply(streamBuilder, this::hasMinimumVersion);

        if (statusUpdateInterval != null && statusUpdateInterval.toMillis() > 0) {
            streamBuilder.withStatusInterval(toIntExact(statusUpdateInterval.toMillis()), TimeUnit.MILLISECONDS);
        }

        PGReplicationStream stream = streamBuilder.start();

        // TODO DBZ-508 get rid of this
        // Needed by tests when connections are opened and closed in a fast sequence
        try {
            Thread.sleep(10);
        }
        catch (Exception e) {
        }
        stream.forceUpdateStatus();
        return stream;
    }

    private Boolean hasMinimumVersion(int version) {
        try {
            return pgConnection().haveMinimumServerVersion(version);
        }
        catch (SQLException e) {
            throw new DebeziumException(e);
        }
    }

    @Override
    public synchronized void close() {
        close(true);
    }

    public synchronized void close(boolean dropSlot) {
        try {
            LOGGER.debug("Closing message decoder");
            messageDecoder.close();
        }
        catch (Throwable e) {
            LOGGER.error("Unexpected error while closing message decoder", e);
        }

        try {
            LOGGER.debug("Closing replication connection");
            super.close();
        }
        catch (Throwable e) {
            LOGGER.error("Unexpected error while closing Postgres connection", e);
        }
        if (dropSlotOnClose && dropSlot) {
            // we're dropping the replication slot via a regular - i.e. not a replication - connection
            try (PostgresConnection connection = new PostgresConnection(connectorConfig.getJdbcConfig(), PostgresConnection.CONNECTION_DROP_SLOT)) {
                connection.dropReplicationSlot(slotName);
            }
            catch (Throwable e) {
                LOGGER.error("Unexpected error while dropping replication slot", e);
            }
        }
    }

    @Override
    public void reconnect() throws SQLException {
        close(false);
        // Don't re-execute initial commands on reconnection
        connection(false);
    }

    protected static class ReplicationConnectionBuilder implements Builder {

        private final PostgresConnectorConfig config;
        private String slotName = DEFAULT_SLOT_NAME;
        private String publicationName = DEFAULT_PUBLICATION_NAME;
        private RelationalTableFilters tableFilter;
        private PostgresConnectorConfig.AutoCreateMode publicationAutocreateMode = PostgresConnectorConfig.AutoCreateMode.ALL_TABLES;
        private PostgresConnectorConfig.LogicalDecoder plugin = PostgresConnectorConfig.LogicalDecoder.DECODERBUFS;
        private boolean dropSlotOnClose = DEFAULT_DROP_SLOT_ON_CLOSE;
        private boolean createFailOverSlot = DEFAULT_CREATE_FAIL_OVER_SLOT;
        private Duration statusUpdateIntervalVal;
        private TypeRegistry typeRegistry;
        private PostgresSchema schema;
        private Properties slotStreamParams = new Properties();
        private PostgresConnection jdbcConnection;

        protected ReplicationConnectionBuilder(PostgresConnectorConfig config) {
            assert config != null;
            this.config = config;
        }

        @Override
        public ReplicationConnectionBuilder withSlot(final String slotName) {
            assert slotName != null;
            this.slotName = slotName;
            return this;
        }

        @Override
        public Builder withPublication(String publicationName) {
            assert publicationName != null;
            this.publicationName = publicationName;
            return this;
        }

        @Override
        public Builder withTableFilter(RelationalTableFilters tableFilter) {
            assert tableFilter != null;
            this.tableFilter = tableFilter;
            return this;
        }

        @Override
        public Builder withPublicationAutocreateMode(PostgresConnectorConfig.AutoCreateMode publicationAutocreateMode) {
            assert publicationName != null;
            this.publicationAutocreateMode = publicationAutocreateMode;
            return this;
        }

        @Override
        public ReplicationConnectionBuilder withPlugin(final PostgresConnectorConfig.LogicalDecoder plugin) {
            assert plugin != null;
            this.plugin = plugin;
            return this;
        }

        @Override
        public ReplicationConnectionBuilder dropSlotOnClose(final boolean dropSlotOnClose) {
            this.dropSlotOnClose = dropSlotOnClose;
            return this;
        }

        @Override
        public ReplicationConnectionBuilder createFailOverSlot(final boolean createFailOverSlot) {
            this.createFailOverSlot = createFailOverSlot;
            return this;
        }

        @Override
        public ReplicationConnectionBuilder streamParams(final String slotStreamParams) {
            if (slotStreamParams != null && !slotStreamParams.isEmpty()) {
                this.slotStreamParams = new Properties();
                String[] paramsWithValues = slotStreamParams.split(";");
                for (String paramsWithValue : paramsWithValues) {
                    String[] paramAndValue = paramsWithValue.split("=");
                    if (paramAndValue.length == 2) {
                        this.slotStreamParams.setProperty(paramAndValue[0], paramAndValue[1]);
                    }
                    else {
                        LOGGER.warn("The following STREAM_PARAMS value is invalid: {}", paramsWithValue);
                    }
                }
            }
            return this;
        }

        @Override
        public ReplicationConnectionBuilder statusUpdateInterval(final Duration statusUpdateInterval) {
            this.statusUpdateIntervalVal = statusUpdateInterval;
            return this;
        }

        @Override
        public Builder jdbcMetadataConnection(PostgresConnection jdbcConnection) {
            this.jdbcConnection = jdbcConnection;
            return this;
        }

        @Override
        public ReplicationConnection build() {
            assert plugin != null : "Decoding plugin name is not set";
            return new PostgresReplicationConnection(config, slotName, publicationName, tableFilter,
                    publicationAutocreateMode, plugin, dropSlotOnClose, createFailOverSlot, statusUpdateIntervalVal,
                    jdbcConnection, typeRegistry, slotStreamParams, schema);
        }

        @Override
        public Builder withTypeRegistry(TypeRegistry typeRegistry) {
            this.typeRegistry = typeRegistry;
            return this;
        }

        @Override
        public Builder withSchema(PostgresSchema schema) {
            this.schema = schema;
            return this;
        }
    }
}
