/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.binlog.jdbc;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.function.Predicate;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.DebeziumException;
import io.debezium.config.CommonConnectorConfig;
import io.debezium.connector.binlog.BinlogConnectorConfig;
import io.debezium.connector.binlog.BinlogOffsetContext;
import io.debezium.connector.binlog.gtid.GtidSet;
import io.debezium.connector.binlog.util.BinlogTimeZones;
import io.debezium.jdbc.JdbcConnection;
import io.debezium.pipeline.spi.OffsetContext;
import io.debezium.pipeline.spi.Partition;
import io.debezium.relational.Column;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import io.debezium.util.Strings;

/**
 * An abstract binlog-based connector connection implementation of {@link JdbcConnection}.
 *
 * @author Jiri Pechanec
 * @author Randall Hauch
 * @author Chris Cranford
 */
public abstract class BinlogConnectorConnection extends JdbcConnection {

    private static final Logger LOGGER = LoggerFactory.getLogger(BinlogConnectorConnection.class);

    private static final String SQL_SHOW_SYSTEM_VARIABLES = "SHOW VARIABLES";
    private static final String SQL_SHOW_SYSTEM_VARIABLES_CHARACTER_SET = "SHOW VARIABLES WHERE Variable_name IN ('character_set_server','collation_server')";
    private static final String SQL_SHOW_SYSTEM_VARIABLES_SQL_MODE = "SHOW VARIABLES WHERE Variable_name = 'sql_mode'";
    private static final String SQL_SHOW_SESSION_VARIABLE_TIME_ZONE = "SHOW SESSION VARIABLES WHERE Variable_name = 'time_zone'";
    private static final String SQL_SHOW_GLOBAL_VARIABLE_SYSTEM_TIME_ZONE = "SHOW GLOBAL VARIABLES WHERE Variable_name = 'system_time_zone'";
    private static final String SQL_SHOW_SESSION_VARIABLE_SSL_VERSION = "SHOW SESSION STATUS LIKE 'Ssl_version'";
    private static final String QUOTED_CHARACTER = "`";
    public static final String MASTER_STATUS_STATEMENT = "SHOW MASTER STATUS";

    private final ConnectionConfiguration connectionConfig;
    private final BinlogFieldReader fieldReader;

    public BinlogConnectorConnection(ConnectionConfiguration configuration, BinlogFieldReader fieldReader) {
        super(configuration.config(), configuration.factory(), initialOperations(), QUOTED_CHARACTER, QUOTED_CHARACTER);
        this.connectionConfig = configuration;
        this.fieldReader = fieldReader;
    }

    private static Operations initialOperations() {
        return statement -> statement.getConnection().setAutoCommit(false);
    }

    @Override
    public Object getColumnValue(ResultSet rs, int columnIndex, Column column, Table table) throws SQLException {
        return fieldReader.readField(rs, columnIndex, column, table);
    }

    @Override
    public String quotedTableIdString(TableId tableId) {
        return tableId.toQuotedString('`');
    }

    @Override
    public String getQualifiedTableName(TableId tableId) {
        return tableId.catalog() + "." + tableId.table();
    }

    /**
     * Retrieves all {@code TableId}s.
     * <p>
     * When {@code catalogName} is non-blank, only tables in that database are returned, using
     * {@code SHOW FULL TABLES ... WHERE Table_Type = 'BASE TABLE'}. If that database cannot be read,
     * for example because it does not exist or the user lacks privileges, the {@link SQLException}
     * is propagated to the caller.
     * <p>
     * When {@code catalogName} is {@code null} or blank, this behaves like {@link #getAllTableIds()}:
     * every readable database is enumerated and unreadable ones are skipped (DBZ-164).
     *
     * @param catalogName the database name to scope the lookup to; may be null or blank for all databases
     * @return set of table ids; never null, possibly empty
     * @throws SQLException if the requested database cannot be read
     */
    @Override
    public Set<TableId> getAllTableIds(String catalogName) throws SQLException {
        if (Strings.isNullOrBlank(catalogName)) {
            // Preserve the historical binlog behaviour: with no scoping catalog, enumerate
            // every readable database and skip unreadable ones (DBZ-164).
            return getAllTableIds();
        }

        // A scoped request must surface an unknown or unreadable database to the caller.
        return readTableIds(catalogName);
    }

    @Override
    public String buildSelectPrimaryKeyBoundaries(TableId tableId, long size, String projection, String orderBy, String condition) {
        StringBuilder sql = new StringBuilder("SELECT ")
                .append(projection)
                .append(" FROM ")
                .append(quotedTableIdString(tableId));
        if (!Strings.isNullOrBlank(condition)) {
            sql.append(" WHERE ")
                    .append(condition);
        }
        sql.append(" ORDER BY ")
                .append(orderBy)
                .append(" LIMIT 1 OFFSET ").append(size);
        return sql
                .toString();
    }

    @Override
    public Optional<Boolean> nullsSortLast() {
        // "any NULLs are considered to have the lowest value"
        // https://mariadb.com/kb/en/null-values/#ordering
        //
        // "NULL values are presented first if you do ORDER BY ... ASC"
        // https://dev.mysql.com/doc/refman/8.0/en/working-with-null.html
        return Optional.of(false);
    }

    public String connectionString() {
        return connectionString(connectionConfig.getUrlPattern());
    }

    public ConnectionConfiguration connectionConfig() {
        return connectionConfig;
    }

    /**
     * Determine whether the current user has the named privilege. If the user has the "ALL" privilege, this
     * method will always return {@code true}.
     *
     * @param grantName the name of the database privilege; may not be null
     * @return {@code true} if the user has the named privilege; {@code false} otherwise
     */
    public boolean userHasPrivileges(String grantName) {
        try {
            return queryAndMap("SHOW GRANTS FOR CURRENT_USER", rs -> {
                while (rs.next()) {
                    String grants = rs.getString(1);
                    LOGGER.debug(grants);
                    if (grants == null) {
                        return false;
                    }
                    grants = grants.toUpperCase();
                    if (grants.contains("ALL") || grants.contains(grantName.toUpperCase())) {
                        return true;
                    }
                }
                return false;
            });
        }
        catch (SQLException e) {
            throw new DebeziumException("Unexpected error while connecting to database and looking at privileges for current user: ", e);
        }
    }

    /**
     * Determine the earliest binlog filename that is still available in the server.
     *
     * @return the name of the earliest binlog filename, or null if there are none
     */
    public String earliestBinlogFilename() {
        // Accumulate the available binlog filenames ...
        List<String> logNames = new ArrayList<>();
        try {
            LOGGER.info("Checking all known binlogs from the database");
            query("SHOW BINARY LOGS", rs -> {
                while (rs.next()) {
                    logNames.add(rs.getString(1));
                }
            });
        }
        catch (SQLException e) {
            throw new DebeziumException("Unexpected error while connecting to the database and looking for binary logs: ", e);
        }

        if (logNames.isEmpty()) {
            return null;
        }
        return logNames.get(0);
    }

    /**
     * Query the database server and get the list of binlog files that are currently available.
     *
     * @return list of binlog files
     */
    public List<String> availableBinlogFiles() {
        List<String> logNames = new ArrayList<>();
        try {
            LOGGER.info("Get all known binlogs");
            query("SHOW BINARY LOGS", rs -> {
                while (rs.next()) {
                    logNames.add(rs.getString(1));
                }
            });
            return logNames;
        }
        catch (SQLException e) {
            throw new DebeziumException("Unexpected error while connecting to the database and looking for binary logs: ", e);
        }
    }

    /**
     * Query the available databases.
     *
     * @return list of databases
     */
    public List<String> availableDatabases() {
        final List<String> databaseNames = new ArrayList<>();
        try {
            query("SHOW DATABASES", rs -> {
                while (rs.next()) {
                    databaseNames.add(rs.getString(1));
                }
            });
            return databaseNames;
        }
        catch (SQLException e) {
            throw new DebeziumException("Unexpected error while getting available databases: ", e);
        }
    }

    /**
     * Get the estimated table size, aka number of rows.
     *
     * @param tableId the table identifier; should never be null
     * @return an optional long-value that may be empty if no data is available or an exception occurred
     */
    public OptionalLong getEstimatedTableSize(TableId tableId) {
        try {
            // Choose how we create statements based on the # of rows.
            // This is approximate and less accurate then COUNT(*),
            // but far more efficient for large InnoDB tables.
            executeWithoutCommitting("USE `" + tableId.catalog() + "`;");
            return queryAndMap("SHOW TABLE STATUS LIKE '" + tableId.table() + "';", rs -> {
                if (rs.next()) {
                    return OptionalLong.of((rs.getLong(5)));
                }
                return OptionalLong.empty();
            });
        }
        catch (SQLException e) {
            LOGGER.debug("Error while getting number of rows in table {}: {}", tableId, e.getMessage(), e);
        }
        return OptionalLong.empty();
    }

    @Override
    public OptionalLong readRowCountEstimate(TableId tableId) {
        // Reuse the InnoDB metadata estimate ("Rows" from SHOW TABLE STATUS); best-effort and only meaningful
        // for the whole table, so it is used by incremental snapshots only when no row filter is present.
        return getEstimatedTableSize(tableId);
    }

    /**
     * Read the charset-related system variables.
     *
     * @return the system variables that are related to server character sets; never null
     */
    public Map<String, String> readCharsetSystemVariables() {
        // Read the system variables from the MySQL instance and get the current database name ...
        LOGGER.debug("Reading charset-related system variables before parsing DDL history.");
        return querySystemVariables(SQL_SHOW_SYSTEM_VARIABLES_CHARACTER_SET);
    }

    /**
     * Read the time zone of the session, in which the server interprets the TIMESTAMP literals of DDL statements, such as
     * the defaults that SHOW CREATE TABLE returns.
     *
     * @return a map containing the time_zone variable; never null
     */
    public Map<String, String> readTimeZoneSystemVariable() {
        return querySystemVariables(SQL_SHOW_SESSION_VARIABLE_TIME_ZONE);
    }

    /**
     * Resolve the time zone of the server, which applies to sessions with the time zone {@code SYSTEM}.
     *
     * @return the time zone of the server, or null if it cannot be resolved
     * @see BinlogTimeZones#serverTimeZone(String, String)
     */
    public ZoneId readServerTimeZone() {
        final String systemTimeZone = querySystemVariables(SQL_SHOW_GLOBAL_VARIABLE_SYSTEM_TIME_ZONE).get(BinlogTimeZones.SYSTEM_TIME_ZONE);
        final ZoneId timeZone = BinlogTimeZones.serverTimeZone(connectionConfig.connectionTimeZone(), systemTimeZone);
        if (timeZone == null) {
            LOGGER.warn("The system time zone '{}' of the server does not identify a time zone, so TIMESTAMP defaults of DDL statements of "
                    + "sessions with the SYSTEM time zone are interpreted in the time zone of the connector. Configure the time zone of the "
                    + "server for the JDBC driver, or set the time_zone of the server to a named time zone or an offset.", systemTimeZone);
        }
        return timeZone;
    }

    /**
     * Read the sql_mode system variable from the server.
     *
     * @return a map containing the sql_mode variable; never null
     */
    public Map<String, String> readSqlModeSystemVariable() {
        LOGGER.debug("Reading sql_mode system variable before parsing DDL history.");
        return querySystemVariables(SQL_SHOW_SYSTEM_VARIABLES_SQL_MODE);
    }

    /**
     * Executes a {@code SET} statement, setting each variable with it's specified value.
     *
     * @param variables key/value variable names as keys and the value(s) to be set
     * @return the constructed {@code SET} database statement; never null
     */
    public String setStatementFor(Map<String, String> variables) {
        StringBuilder sb = new StringBuilder("SET ");
        boolean first = true;
        List<String> varNames = new ArrayList<>(variables.keySet());
        Collections.sort(varNames);
        for (String varName : varNames) {
            if (first) {
                first = false;
            }
            else {
                sb.append(", ");
            }
            sb.append(varName).append("=");
            String value = variables.get(varName);
            if (value == null) {
                value = "";
            }
            if (value.contains(",") || value.contains(";")) {
                value = "'" + value + "'";
            }
            sb.append(value);
        }
        return sb.append(";").toString();
    }

    /**
     * Determines whether the binlog format used by the database server is {@code binlog_row_image='FULL'}.
     *
     * @return {@code true} if the {@code binlog_row_image} is set to {@code FULL}, {@code false} otherwise
     */
    public boolean isBinlogRowImageFull() {
        return isBinlogRowImage("FULL");
    }

    /**
     * Determines whether the binlog format used by the database server is {@code binlog_row_image='NOBLOB'}.
     *
     * @return {@code true} if the {@code binlog_row_image} is set to {@code NOBLOB}, {@code false} otherwise
     */
    public boolean isBinlogRowImageNoblob() {
        return isBinlogRowImage("NOBLOB");
    }

    /**
     * Determines whether the binlog format used by the database server is {@code binlog_row_image='FULL'} or
     * {@code binlog_row_image='NOBLOB'}.
     *
     * @return {@code true} if the {@code binlog_row_image} is set to {@code FULL} or {@code NOBLOB}, {@code false} otherwise
     */
    public boolean isBinlogRowImageFullOrNoblob() {
        return isBinlogRowImageFull() || isBinlogRowImageNoblob();
    }

    protected boolean isBinlogRowImage(String expectedType) {
        try {
            final String rowImage = queryAndMap("SHOW GLOBAL VARIABLES LIKE 'binlog_row_image'", rs -> {
                if (rs.next()) {
                    return rs.getString(2);
                }
                // This setting was introduced in MySQL 5.6+ with default of 'FULL'.
                // For older versions, assume 'FULL'.
                return "FULL";
            });
            LOGGER.debug("binlog_row_image={}", rowImage);
            return expectedType.equalsIgnoreCase(rowImage);
        }
        catch (SQLException e) {
            throw new DebeziumException("Unexpected error while connecting to the database and looking at BINLOG_ROW_IMAGE mode: ", e);
        }
    }

    /**
     * Determines whether the binlog carries FULL table metadata, i.e. {@code binlog_row_metadata='FULL'}.
     * When enabled, every {@code TABLE_MAP} event includes column names, types, charsets, enum/set values
     * and the primary key, which is required by the binlog-metadata-based schema mode.
     *
     * @return {@code true} if {@code binlog_row_metadata} is set to {@code FULL}, {@code false} otherwise
     *         (including on servers that do not expose the variable, e.g. MySQL 5.7, where it defaults to MINIMAL)
     */
    public boolean isBinlogRowMetadataFull() {
        try {
            final String rowMetadata = queryAndMap("SHOW GLOBAL VARIABLES LIKE 'binlog_row_metadata'", rs -> {
                if (rs.next()) {
                    return rs.getString(2);
                }
                // The variable was introduced in MySQL 8.0 with a default of 'MINIMAL'.
                // On servers that do not expose it (e.g. MySQL 5.7) FULL metadata is not available.
                return "MINIMAL";
            });
            LOGGER.debug("binlog_row_metadata={}", rowMetadata);
            return "FULL".equalsIgnoreCase(rowMetadata);
        }
        catch (SQLException e) {
            throw new DebeziumException("Unexpected error while connecting to the database and looking at BINLOG_ROW_METADATA mode: ", e);
        }
    }

    /**
     * Determine whether the database server has the row-level binlog enabled.
     *
     * @return {@code true} if the server's {@code binlog_format} is set to {@code ROW}, {@code false} otherwise
     */
    public boolean isBinlogFormatRow() {
        try {
            final String mode = queryAndMap("SHOW GLOBAL VARIABLES LIKE 'binlog_format'", rs -> rs.next() ? rs.getString(2) : "");
            LOGGER.debug("binlog_format={}", mode);
            return "ROW".equalsIgnoreCase(mode);
        }
        catch (SQLException e) {
            throw new DebeziumException("Unexpected error while connecting to the database and looking at BINLOG_FORMAT mode: ", e);
        }
    }

    /**
     * Read the database server's default character sets for existing databases.
     *
     * @return the map of database names and their default character sets; never null
     */
    public Map<String, DatabaseLocales> readDatabaseCollations() {
        LOGGER.debug("Reading default database charsets");
        try {
            return queryAndMap("SELECT schema_name, default_character_set_name, default_collation_name FROM information_schema.schemata", rs -> {
                final Map<String, DatabaseLocales> charsets = new HashMap<>();
                while (rs.next()) {
                    String databaseName = rs.getString(1);
                    String characterSet = rs.getString(2);
                    String collationName = rs.getString(3);
                    if (databaseName != null && (characterSet != null || collationName != null)) {
                        charsets.put(databaseName, new DatabaseLocales(characterSet, collationName));
                        LOGGER.debug("\t{} = {}, {}",
                                Strings.pad(databaseName, 45, ' '),
                                Strings.pad(characterSet, 45, ' '),
                                Strings.pad(collationName, 45, ' '));
                    }
                }
                return charsets;
            });
        }
        catch (SQLException e) {
            throw new DebeziumException("Error reading default database charsets: " + e.getMessage(), e);
        }
    }

    /**
     * Return whether the table identifiers are case-sensitive.
     *
     * @return {@code true} if the table identifiers are case-sensitive, {@code false} otherwise
     */
    public boolean isTableIdCaseSensitive() {
        return !"0".equals(readSystemVariables().get(BinlogSystemVariables.LOWER_CASE_TABLE_NAMES));
    }

    /**
     * Result of getAllTableIds containing both table IDs and readable database names.
     */
    public static class TablesWithReadableDatabases {
        private final Set<TableId> tableIds;
        private final Set<String> readableDatabaseNames;

        public TablesWithReadableDatabases(Set<TableId> tableIds, Set<String> readableDatabaseNames) {
            this.tableIds = tableIds;
            this.readableDatabaseNames = readableDatabaseNames;
        }

        public Set<TableId> getTableIds() {
            return tableIds;
        }

        public Set<String> getReadableDatabaseNames() {
            return readableDatabaseNames;
        }
    }

    /**
     * Retrieves all {@code TableId}s in all available databases.
     * This method uses MySQL/MariaDB specific "SHOW FULL TABLES" queries.
     * <p>
     * This is equivalent to calling {@link #getAllTableIds(String)} with a {@code null} or blank catalog.
     *
     * @return set of all table ids for existing table objects
     * @throws SQLException if a database exception occurred
     */
    public Set<TableId> getAllTableIds() throws SQLException {
        return getAllTableIdsWithReadableDatabases().getTableIds();
    }

    /**
     * Retrieves all {@code TableId}s in all available databases along with the list of
     * databases that were successfully read.
     * This method uses MySQL/MariaDB specific "SHOW FULL TABLES" queries which are more
     * accurate than JDBC metadata for these databases.
     *
     * @return result containing both table IDs and readable database names
     * @throws SQLException if a database exception occurred
     */
    public TablesWithReadableDatabases getAllTableIdsWithReadableDatabases() throws SQLException {
        // -------------------
        // READ DATABASE NAMES
        // -------------------
        // Get the list of databases ...
        LOGGER.info("Read list of available databases");
        final List<String> databaseNames = availableDatabases();
        LOGGER.info("\t list of available databases is: {}", databaseNames);

        // -------------------
        // READ DATABASE NAMES
        // -------------------
        // Get the list of databases ...
        LOGGER.info("Read list of available tables in each database");
        final Set<TableId> tableIds = new HashSet<>();
        final Set<String> readableDatabaseNames = new HashSet<>();

        for (String dbName : databaseNames) {
            try {
                // MySQL sometimes considers some local files as databases (see DBZ-164),
                // so we will simply try each one and ignore the problematic ones
                tableIds.addAll(readTableIds(dbName));
                readableDatabaseNames.add(dbName);
            }
            catch (SQLException e) {
                // We were unable to execute the query or process the results, so skip this
                LOGGER.warn("\t skipping database '{}' due to error reading tables: {}", dbName, e.getMessage());
            }
        }

        return new TablesWithReadableDatabases(tableIds, readableDatabaseNames);
    }

    /**
     * Reads the base tables of one database using the MySQL/MariaDB specific {@code SHOW FULL TABLES} query.
     * <p>
     * Unlike the all-databases path, this does not swallow {@link SQLException}: a caller that asked for a
     * specific database should learn that it cannot be read.
     *
     * @param databaseName the database to read; should not be null
     * @return set of table ids in the database; never null, possibly empty
     * @throws SQLException if the database cannot be read
     */
    private Set<TableId> readTableIds(String databaseName) throws SQLException {
        final Set<TableId> tableIds = new HashSet<>();
        query("SHOW FULL TABLES IN " + quoteIdentifier(databaseName) + " where Table_Type = 'BASE TABLE'", rs -> {
            while (rs.next()) {
                tableIds.add(new TableId(databaseName, null, rs.getString(1)));
            }
        });
        return tableIds;
    }

    /**
     * Determine whether the binlog position as set in the offset details is available on the server.
     *
     * @param config the connector configuration; should not be null
     * @param gtid the GTID from the connector offsets; may be null
     * @param binlogFileName the binlog file name from the connector offsets; may be null
     * @return {@code true} if the binlog position is available, {@code false} otherwise
     */
    @SuppressWarnings("BooleanMethodIsAlwaysInverted")
    public boolean isBinlogPositionAvailable(BinlogConnectorConfig config, String gtid, String binlogFileName) {
        if (gtid != null) {
            if (gtid.trim().isEmpty()) {
                // Start at the beginning
                return true;
            }

            GtidSet availableGtidSet = knownGtidSet();
            if (availableGtidSet.isEmpty()) {
                // Last offsets had GTIDs but the server does not use them
                LOGGER.info("Connector used GTIDs previously, but server does not know of any GTIDs or they are not enabled");
                return false;
            }

            // GTIDs are enabled, used previously, retain only the ranges allowed
            GtidSet gtidSet = config.getGtidSetFactory().createGtidSet(gtid).retainAll(config.getGtidSourceFilter());
            LOGGER.info("GTID Set retained: '{}'", gtidSet);

            // Get the GTID set that is available on the server
            if (gtidSet.isContainedWithin(availableGtidSet)) {
                LOGGER.info("The server's GTID set '{}' contains the connector's stored GTID set '{}'; checking whether any still-needed GTIDs have been purged",
                        availableGtidSet, gtidSet);

                final GtidSet knownServerSet = availableGtidSet.retainAll(config.getGtidSourceFilter());
                final GtidSet gtidSetToReplicate = subtractGtidSet(knownServerSet, gtidSet);
                final GtidSet purgedGtidSet = purgedGtidSet();
                LOGGER.info("Server has already purged '{}' GTIDs", purgedGtidSet);

                final GtidSet nonPurgedGtidSetTemplate = subtractGtidSet(gtidSetToReplicate, purgedGtidSet);
                LOGGER.info("GTIDs known by the server but not processed yet '{}', for replication are available only '{}'",
                        gtidSetToReplicate, nonPurgedGtidSetTemplate);

                if (!gtidSetToReplicate.equals(nonPurgedGtidSetTemplate)) {
                    LOGGER.info("Some of the GTIDs needed to replicate have been already purged");
                    return false;
                }
                return true;
            }

            LOGGER.info("Connector last known GTIDs are '{}', but server has '{}'", gtidSet, availableGtidSet);
            return false;
        }

        if (Strings.isNullOrBlank(binlogFileName)) {
            // Start at the current position
            return true;
        }

        // Accumulate the available binlog filenames, and compare with the one we're supposed to use
        List<String> logNames = availableBinlogFiles();
        boolean found = logNames.stream().anyMatch(binlogFileName::equals);
        if (!found && LOGGER.isInfoEnabled()) {
            LOGGER.info("Connector requires binlog file '{}', but server only has {}", binlogFileName, String.join(", ", logNames));
        }
        else if (found && LOGGER.isInfoEnabled()) {
            LOGGER.info("Server has the binlog file '{}' required by the connector", binlogFileName);
        }

        return found;
    }

    /**
     * Read the SSL version session variable.
     *
     * @return the session variable value related to the session SSL version
     */
    public String getSessionVariableForSslVersion() {
        final String SSL_VERSION = "Ssl_version";
        LOGGER.debug("Reading session variable for Ssl Version");
        Map<String, String> sessionVariables = querySystemVariables(SQL_SHOW_SESSION_VARIABLE_SSL_VERSION);
        if (!sessionVariables.isEmpty() && sessionVariables.containsKey(SSL_VERSION)) {
            return sessionVariables.get(SSL_VERSION);
        }
        return null;
    }

    public boolean validateLogPosition(Partition partition, OffsetContext offset, CommonConnectorConfig config) {
        final BinlogConnectorConfig binlogConfig = (BinlogConnectorConfig) config;
        final BinlogOffsetContext offsetContext = (BinlogOffsetContext) offset;
        // When the user has opted to ignore GTID during recovery, treat the stored GTID as if it
        // were absent so that isBinlogPositionAvailable falls through to binlog file/position
        // validation — consistent with the bypass already applied in shouldRecoverUsingGtid().
        final String gtidSet = binlogConfig.shouldIgnoreGtidOnRecovery()
                ? null
                : offsetContext.gtidSet();
        final String binlogFilename = offsetContext.getSource().binlogFilename();
        return isBinlogPositionAvailable(binlogConfig, gtidSet, binlogFilename);
    }

    public String binaryLogStatusStatement() {
        return MASTER_STATUS_STATEMENT;
    }

    /**
     * Determine whether the server has enabled GTID support.
     *
     * @return {@code false} if the server has not enabled GTIDs, {@code true} otherwise
     */
    public abstract boolean isGtidModeEnabled();

    /**
     * Returns the most recent executed GTID set or position.
     *
     * @return the string representation of the most recent executed GTID set or position; never null but
     *         will be empty if the server does not support or has not processed any GTID
     */
    public abstract GtidSet knownGtidSet();

    /**
     * Determines the difference between two GTID sets.
     *
     * @param set1 the first set; should never be null
     * @param set2 the second set; should never be null
     * @return the subtraction of the two sets in a new GtidSet instance; never null
     */
    public abstract GtidSet subtractGtidSet(GtidSet set1, GtidSet set2);

    /**
     * Get the purged GTID values from the server.
     *
     * @return A GTID set; may be empty of GTID support is not enabled or if none have been purged
     */
    public abstract GtidSet purgedGtidSet();

    /**
     * Apply the include/exclude GTID source filters to the current offset's GTID set and merge them onto the
     * currently available GTID set from the database server.<p></p>
     *
     * The merging behavior of this method might seem a bit strange at first. It's required in order for Debezium
     * to consume a binlog that has multi-source replication enabled, if a fail-over has to occur. In such a case,
     * the server thta Debezium is failing over to might have a different set of sources, but still include the
     * sources required for Debezium to continue to function. The database does not allow downstream replicas to
     * connect if the GTID set does not contain GTIDs for all channels that the server is replicating from, even
     * if the server does not have the data needed by the client.<p></p>
     *
     * To get around this, we can have Debezium merge the GTID set with whatever is on the server, so that the
     * database will allow it to connect. See <a href="https://issues.redhat.com/browse/DBZ-143">DBZ-143</a>.<p></p>
     *
     * This method does not mutate any state in the context.
     *
     * @param gtidSourceFilter the source filter
     * @param offsetGtids the gtids from the offsets
     * @param availableServerGtidSet the GTID set currently available in the server
     * @param purgedServerGtidSet the GTID set already purged by the server
     * @return A GTID set meant for consuming from a binlog; may return null if the SourceInfo has no GTIDs and none filtered
     */
    public abstract GtidSet filterGtidSet(Predicate<String> gtidSourceFilter,
                                          String offsetGtids,
                                          GtidSet availableServerGtidSet,
                                          GtidSet purgedServerGtidSet);

    /**
     * Read the system variables.
     *
     * @return all the system variables; never null
     */
    protected Map<String, String> readSystemVariables() {
        // Read the system variables from the MySQL instance and get the current database name ...
        LOGGER.debug("Reading system variables");
        return querySystemVariables(SQL_SHOW_SYSTEM_VARIABLES);
    }

    private Map<String, String> querySystemVariables(String statement) {
        final Map<String, String> variables = new HashMap<>();
        try {
            query(statement, rs -> {
                while (rs.next()) {
                    String varName = rs.getString(1);
                    String value = rs.getString(2);
                    if (varName != null && value != null) {
                        variables.put(varName, value);
                        LOGGER.debug("\t{} = {}", Strings.pad(varName, 45, ' '), Strings.pad(value, 45, ' '));
                    }
                }
            });
        }
        catch (SQLException e) {
            throw new DebeziumException("Error reading MySQL variables: " + e.getMessage(), e);
        }
        return variables;
    }

    public static class DatabaseLocales {
        private final String charset;
        private final String collation;

        public DatabaseLocales(String charset, String collation) {
            this.charset = charset;
            this.collation = collation;
        }

        public void appendToDdlStatement(String dbName, StringBuilder ddl) {
            if (charset != null) {
                LOGGER.debug("Setting default charset '{}' for database '{}'", charset, dbName);
                ddl.append(" CHARSET ").append(charset);
            }
            else {
                LOGGER.info("Default database charset for '{}' not found", dbName);
            }
            if (collation != null) {
                LOGGER.debug("Setting default collation '{}' for database '{}'", collation, dbName);
                ddl.append(" COLLATE ").append(collation);
            }
            else {
                LOGGER.info("Default database collation for '{}' not found", dbName);
            }
        }
    }

}
