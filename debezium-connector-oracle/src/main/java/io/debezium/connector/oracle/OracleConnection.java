/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle;

import java.sql.CallableStatement;
import java.sql.Clob;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.function.Predicate;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.RetriableException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.DebeziumException;
import io.debezium.annotation.VisibleForTesting;
import io.debezium.config.CommonConnectorConfig;
import io.debezium.config.Field;
import io.debezium.connector.oracle.OracleConnectorConfig.ConnectorAdapter;
import io.debezium.connector.oracle.jdbc.OracleDatabaseSettings;
import io.debezium.connector.oracle.logminer.SqlUtils;
import io.debezium.connector.oracle.relational.OracleColumnEditor;
import io.debezium.connector.oracle.relational.OracleRelationalMetadataFactory;
import io.debezium.connector.oracle.util.OracleUtils;
import io.debezium.connector.oracle.util.OracleZeroDates;
import io.debezium.jdbc.JdbcConfiguration;
import io.debezium.jdbc.JdbcConnection;
import io.debezium.pipeline.source.snapshot.incremental.ChunkQueryBuilder;
import io.debezium.pipeline.spi.OffsetContext;
import io.debezium.pipeline.spi.Partition;
import io.debezium.relational.Attribute;
import io.debezium.relational.Column;
import io.debezium.relational.ColumnEditor;
import io.debezium.relational.RelationalDatabaseConnectorConfig;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import io.debezium.relational.Tables.ColumnNameFilter;
import io.debezium.spi.schema.DataCollectionId;
import io.debezium.util.Strings;

import oracle.jdbc.OracleTypes;
import oracle.sql.CharacterSet;
import oracle.sql.json.OracleJsonObject;

public class OracleConnection extends JdbcConnection {

    private final static Logger LOGGER = LoggerFactory.getLogger(OracleConnection.class);

    /**
     * Logs each zero date read from the database; set this logger's level to {@code ERROR} to silence the warnings.
     */
    private final static Logger ZERO_DATE_LOGGER = LoggerFactory.getLogger(LOGGER.getName() + ".ZeroDates");

    /**
     * Returned by column metadata in Oracle if no scale is set;
     */
    private static final int ORACLE_UNSET_SCALE = -127;

    /**
     * Pattern to identify system generated indices and column names.
     */
    private static final Pattern SYS_NC_PATTERN = Pattern.compile("^SYS_NC(?:_OID|_ROWINFO|[0-9][0-9][0-9][0-9][0-9])\\$$");

    /**
     * Pattern to identify abstract data type indices and column names.
     */
    private static final Pattern ADT_INDEX_NAMES_PATTERN = Pattern.compile("^\".*\"\\.\".*\".*");

    /**
     * Pattern to identify a hidden column based on redefining a table with the {@code ROWID} option.
     */
    private static final Pattern MROW_PATTERN = Pattern.compile("^M_ROW\\$\\$");

    /**
     * A field for the raw jdbc url. This field has no default value.
     */
    private static final Field URL = Field.create("url", "Raw JDBC url");

    private static final String QUOTED_CHARACTER = "\"";
    private static final String CDB_ROOT = "cdb$root";

    private final int queryFetchSize;
    private OracleDatabaseVersion databaseVersion;
    private String lastSessionContainerName;
    private boolean recordColumnOrder;
    private String databaseIncarnation;
    private String pdbName;

    public OracleConnection(OracleConnectorConfig connectorConfig, boolean autoCommit) {
        this(connectorConfig.getJdbcConfig(), connectorConfig.getQueryFetchSize(), autoCommit);
        this.recordColumnOrder = connectorConfig.isLogMiningDroppedTableRecovery();
        this.pdbName = connectorConfig.getPdbName();
    }

    public OracleConnection(OracleConnectorConfig connectorConfig, JdbcConfiguration jdbcConfig, boolean autoCommit) {
        this(jdbcConfig, connectorConfig.getQueryFetchSize(), autoCommit);
        this.recordColumnOrder = connectorConfig.isLogMiningDroppedTableRecovery();
        this.pdbName = connectorConfig.getPdbName();
    }

    @VisibleForTesting
    public OracleConnection(JdbcConfiguration config, boolean autoCommit) {
        this(config, 10, autoCommit);
    }

    private OracleConnection(JdbcConfiguration config, int queryFetchSize, boolean autoCommit) {
        this(config, resolveConnectionFactory(config), queryFetchSize, autoCommit);
    }

    @VisibleForTesting
    public OracleConnection(JdbcConfiguration config, ConnectionFactory connectionFactory, boolean autoCommit) {
        this(config, connectionFactory, 10, autoCommit);
    }

    private OracleConnection(JdbcConfiguration config, ConnectionFactory connectionFactory, int queryFetchSize, boolean autoCommit) {
        super(config, connectionFactory, initialOperations(autoCommit), QUOTED_CHARACTER, QUOTED_CHARACTER);
        LOGGER.trace("JDBC connection string: " + connectionString(config));
        this.queryFetchSize = queryFetchSize;
    }

    private static Operations initialOperations(boolean autoCommit) {
        return statement -> statement.getConnection().setAutoCommit(autoCommit);
    }

    public synchronized void setSessionToPdb(String pdbName) {
        setContainerAs(pdbName);
        lastSessionContainerName = pdbName;
    }

    public synchronized void resetSessionToCdb() {
        setContainerAs(CDB_ROOT);
        lastSessionContainerName = CDB_ROOT;
    }

    @Override
    public synchronized Connection connection(boolean executeOnConnect) throws SQLException {
        final boolean wasConnected = isConnected();
        final Connection connection = super.connection(executeOnConnect);
        if (!wasConnected) {
            // The new session can be of another incarnation of the database
            databaseIncarnation = null;
            restoreSessionContainer(connection);
        }
        return connection;
    }

    @Override
    public synchronized void reconnect() throws SQLException {
        super.reconnect();
        databaseIncarnation = null;
        restoreSessionContainer(connection());
    }

    @Override
    public synchronized void close() throws SQLException {
        // A connection that is explicitly closed and reused starts over in the default container.
        lastSessionContainerName = null;
        super.close();
    }

    private void restoreSessionContainer(Connection connection) throws SQLException {
        if (lastSessionContainerName == null) {
            return;
        }
        // The physical connection was re-established, which places the new session in the default
        // container of the service. Switch back to the container the session was last set to.
        LOGGER.debug("Restoring session container to '{}' after reconnect.", lastSessionContainerName);
        try (Statement statement = connection.createStatement()) {
            statement.execute("alter session set container=" + statement.enquoteIdentifier(lastSessionContainerName, false));
        }
        catch (SQLException e) {
            // Close the physical connection so that the next call reconnects and retries the switch,
            // rather than continuing to use a session in the wrong container.
            try {
                connection.close();
            }
            catch (SQLException closeException) {
                e.addSuppressed(closeException);
            }
            throw e;
        }
    }

    private void setContainerAs(String containerName) {
        Statement statement = null;
        try {
            statement = connection().createStatement();
            statement.execute("alter session set container=" + statement.enquoteIdentifier(containerName, false));
        }
        catch (SQLException e) {
            throw new DebeziumException("Failed to set session container to " + containerName, e);
        }
        finally {
            if (statement != null) {
                try {
                    statement.close();
                }
                catch (SQLException e) {
                    LOGGER.error("Couldn't close statement", e);
                }
            }
        }
    }

    public OracleDatabaseVersion getOracleVersion() {
        if (databaseVersion == null) {
            databaseVersion = resolveOracleDatabaseVersion();
        }
        return databaseVersion;
    }

    private OracleDatabaseVersion resolveOracleDatabaseVersion() {
        try {
            return OracleDatabaseVersion.parse(connection().getMetaData());
        }
        catch (SQLException e) {
            throw new RetriableException("Failed to resolve Oracle database version", e);
        }
    }

    @Override
    public Set<TableId> readTableNames(String catalogName, String schemaNamePattern, String tableNamePattern,
                                       String[] tableTypes)
            throws SQLException {

        Set<TableId> tableIds = super.readTableNames(null, schemaNamePattern, tableNamePattern, tableTypes);

        return tableIds.stream()
                .map(t -> new TableId(catalogName, t.schema(), t.table()))
                .collect(Collectors.toSet());
    }

    /**
     * Retrieves all {@code TableId} in a given database catalog, filtering certain ids that
     * should be omitted from the returned set such as special spatial tables and index-organized
     * tables.
     *
     * @param catalogName the catalog/database name
     * @return set of all table ids for existing table objects
     * @throws SQLException if a database exception occurred
     */
    @Override
    public Set<TableId> getAllTableIds(String catalogName) throws SQLException {
        final String query = "select owner, table_name from all_tables " +
        // filter special spatial tables
                "where table_name NOT LIKE 'MDRT_%' " +
                "and table_name NOT LIKE 'MDRS_%' " +
                "and table_name NOT LIKE 'MDXT_%' " +
                // filter index-organized-tables
                "and (table_name NOT LIKE 'SYS_IOT_OVER_%' and IOT_NAME IS NULL) " +
                // filter nested tables
                "and nested = 'NO'" +
                // filter parent tables of nested tables
                "and table_name not in (select PARENT_TABLE_NAME from ALL_NESTED_TABLES)";

        Set<TableId> tableIds = new HashSet<>();
        query(query, (rs) -> {
            while (rs.next()) {
                tableIds.add(new TableId(catalogName, rs.getString(1), rs.getString(2)));
            }
            LOGGER.trace("TableIds are: {}", tableIds);
        });

        return tableIds;
    }

    @Override
    protected String resolveCatalogName(String catalogName) {
        final String pdbName = OracleUtils.getObjectName(config().getString("pdb.name"));
        final String databaseName = OracleUtils.getObjectName(config().getString("dbname"));
        return !OracleUtils.isObjectNameNullOrEmpty(pdbName) ? pdbName : databaseName;
    }

    @Override
    public List<String> readTableUniqueIndices(DatabaseMetaData metadata, TableId id) throws SQLException {
        return super.readTableUniqueIndices(metadata, id.toDoubleQuoted());
    }

    @Override
    public List<String> readPrimaryKeyNames(DatabaseMetaData metadata, TableId id) throws SQLException {
        final List<String> pkColumnNames = super.readPrimaryKeyNames(metadata, id);
        // A primary key can be defined on an object attribute or a system generated column, such as with
        // an XML schema-based XMLTYPE table. These columns are not part of the table's column metadata,
        // so rather than using only a partial key, the table is treated as if it has no primary key.
        if (pkColumnNames.stream().anyMatch(columnName -> !isRelationalColumnName(columnName))) {
            LOGGER.debug("Table {} primary key {} references non-relational columns and is ignored.", id, pkColumnNames);
            return new ArrayList<>();
        }
        return pkColumnNames;
    }

    @Override
    public Optional<Instant> getCurrentTimestamp() throws SQLException {
        return queryAndMap("SELECT CURRENT_TIMESTAMP FROM DUAL",
                rs -> rs.next() ? Optional.of(rs.getTimestamp(1).toInstant()) : Optional.empty());
    }

    @Override
    protected boolean isTableUniqueIndexIncluded(String indexName, String columnName) {
        return isRelationalColumnName(columnName);
    }

    private static boolean isRelationalColumnName(String columnName) {
        if (columnName != null) {
            return !SYS_NC_PATTERN.matcher(columnName).matches()
                    && !ADT_INDEX_NAMES_PATTERN.matcher(columnName).matches()
                    && !MROW_PATTERN.matcher(columnName).matches();
        }
        return false;
    }

    @Override
    protected void initializeStatement(Statement statement) throws SQLException {
        statement.setFetchSize(queryFetchSize);

        super.initializeStatement(statement);
    }

    /**
     * Get the current, most recent system change number.
     *
     * @return the current system change number
     * @throws SQLException if an exception occurred
     * @throws IllegalStateException if the query does not return at least one row
     */
    public Scn getCurrentScn() throws SQLException {
        return queryAndMap("SELECT CURRENT_SCN FROM V$DATABASE", (rs) -> {
            if (rs.next()) {
                return Scn.valueOf(rs.getString(1));
            }
            throw new IllegalStateException("Could not get SCN");
        });
    }

    /**
     * Generate a given table's DDL metadata.
     *
     * @param tableId table identifier, should never be {@code null}
     * @return generated DDL
     * @throws SQLException if an exception occurred obtaining the DDL metadata
     * @throws NonRelationalTableException the table is not a relational table
     */
    public String getTableMetadataDdl(TableId tableId) throws SQLException, NonRelationalTableException {
        boolean currentAutoCommit = false;
        try {
            // Check the current auto-commit mode and if set, record and temporarily disable
            currentAutoCommit = connection().getAutoCommit();
            if (currentAutoCommit) {
                setAutoCommit(false);
            }

            // This table contains all available objects that are considered relational & object based.
            // By querying for TABLE_TYPE is null, we are explicitly confirming what if an entry exists
            // that the table is in-fact a relational table and if the result set is empty, the object
            // is another type, likely an object-based table, in which case we cannot generate DDL.
            final String tableType = "SELECT COUNT(1) FROM ALL_ALL_TABLES WHERE OWNER=? AND TABLE_NAME=? AND TABLE_TYPE IS NULL";
            if (prepareQueryAndMap(tableType,
                    ps -> {
                        ps.setString(1, tableId.schema());
                        ps.setString(2, tableId.table());
                    },
                    rs -> rs.next() ? rs.getInt(1) : 0) == 0) {
                throw new NonRelationalTableException("Table " + tableId + " was not found in ALL_ALL_TABLES, " +
                        "which could mean its a grant/permission issue or it's not a relational table.");
            }

            // The storage and segment attributes aren't necessary
            executeWithoutCommitting("begin dbms_metadata.set_transform_param(DBMS_METADATA.SESSION_TRANSFORM, 'STORAGE', false); end;");
            executeWithoutCommitting("begin dbms_metadata.set_transform_param(DBMS_METADATA.SESSION_TRANSFORM, 'SEGMENT_ATTRIBUTES', false); end;");
            // In case DDL is returned as multiple DDL statements, this allows the parser to parse each separately.
            // This is only critical during streaming as during snapshot the table structure is built from JDBC driver queries.
            executeWithoutCommitting("begin dbms_metadata.set_transform_param(DBMS_METADATA.SESSION_TRANSFORM, 'SQLTERMINATOR', true); end;");
            return prepareQueryAndMap(
                    "SELECT dbms_metadata.get_ddl('TABLE',?,?) FROM DUAL",
                    ps -> {
                        ps.setString(1, tableId.table());
                        ps.setString(2, tableId.schema());
                    },
                    rs -> {
                        if (!rs.next()) {
                            throw new DebeziumException("Could not get DDL metadata for table: " + tableId);
                        }

                        Object res = rs.getObject(1);
                        return ((Clob) res).getSubString(1, (int) ((Clob) res).length());
                    });
        }
        finally {
            executeWithoutCommitting("begin dbms_metadata.set_transform_param(DBMS_METADATA.SESSION_TRANSFORM, 'DEFAULT'); end;");

            // Restore previous auto-commit mode, if set.
            if (currentAutoCommit) {
                setAutoCommit(true);
            }
        }
    }

    /**
     * Get the current connection's session statistic by name.
     *
     * @param name the name of the statistic to be fetched, must not be {@code null}
     * @return the session statistic value, never {@code null}
     * @throws SQLException if an exception occurred obtaining the session statistic value
     */
    public Long getSessionStatisticByName(String name) throws SQLException {
        return queryAndMap("SELECT VALUE FROM v$statname n, v$mystat m WHERE n.name='" + name +
                "' AND n.statistic#=m.statistic#", rs -> rs.next() ? rs.getLong(1) : 0L);
    }

    /**
     * Returns whether the given table exists or not.
     *
     * @param tableId table id, should not be {@code null}
     * @return true if the table exists, false if it does not
     * @throws SQLException if a database exception occurred
     */
    public boolean isTableExists(TableId tableId) throws SQLException {
        if (Strings.isNullOrBlank(tableId.schema())) {
            return prepareQueryAndMap("SELECT COUNT(1) FROM USER_TABLES WHERE TABLE_NAME=?",
                    ps -> ps.setString(1, tableId.table()),
                    rs -> rs.next() && rs.getLong(1) > 0);
        }
        return prepareQueryAndMap("SELECT COUNT(1) FROM ALL_TABLES WHERE OWNER=? AND TABLE_NAME=?",
                ps -> {
                    ps.setString(1, tableId.schema());
                    ps.setString(2, tableId.table());
                },
                rs -> rs.next() && rs.getLong(1) > 0);
    }

    /**
     * Returns whether the given table is empty or not.
     *
     * @param tableId table id, should not be {@code null}
     * @return true if the table has no records, false otherwise
     * @throws SQLException if a database exception occurred
     */
    public boolean isTableEmpty(TableId tableId) throws SQLException {
        return getRowCount(tableId) == 0L;
    }

    /**
     * Returns the number of rows in a given table.
     *
     * @param tableId table id, should not be {@code null}
     * @return the number of rows
     * @throws SQLException if a database exception occurred
     */
    public long getRowCount(TableId tableId) throws SQLException {
        return queryAndMap("SELECT COUNT(1) FROM " + quotedTableIdString(tableId), rs -> {
            if (rs.next()) {
                return rs.getLong(1);
            }
            return 0L;
        });
    }

    public <T> T singleOptionalValue(String query, ResultSetExtractor<T> extractor) throws SQLException {
        return queryAndMap(query, rs -> rs.next() ? extractor.apply(rs) : null);
    }

    /**
     * Gets the first system change number in both archive and redo logs.
     *
     * @param archiveLogRetention retention of the archive log
     * @param archiveDestinationNames name of the archive log destinations to be used for reading archive logs
     * @return the oldest system change number
     * @throws SQLException      if a database exception occurred
     * @throws DebeziumException if the oldest system change number cannot be found due to no logs available
     */
    public Optional<Scn> getFirstScnInLogs(Duration archiveLogRetention, List<String> archiveDestinationNames) throws SQLException {

        final String oldestFirstChangeQuery = SqlUtils.oldestFirstChangeQuery(archiveLogRetention, archiveDestinationNames);
        final String oldestScn = singleOptionalValue(oldestFirstChangeQuery, rs -> rs.getString(1));

        if (oldestScn == null) {
            return Optional.empty();
        }

        LOGGER.trace("Oldest SCN in logs is '{}'", oldestScn);
        return Optional.of(Scn.valueOf(oldestScn));
    }

    public boolean validateLogPosition(Partition partition, OffsetContext offset, CommonConnectorConfig config) {
        final OracleConnectorConfig connectorConfig = (OracleConnectorConfig) config;
        final Duration archiveLogRetention = connectorConfig.getArchiveLogRetention();
        final List<String> archiveDestinationNames = connectorConfig.getArchiveDestinationNameResolver().getDestinationNames(this);
        final Scn storedOffset = ((OracleConnectorConfig) config).getAdapter().getOffsetScn((OracleOffsetContext) offset);

        try {
            Optional<Scn> firstAvailableScn = getFirstScnInLogs(archiveLogRetention, archiveDestinationNames);
            return firstAvailableScn.filter(isLessThanOrEqualTo(storedOffset)).isPresent();
        }
        catch (SQLException e) {
            throw new DebeziumException("Unable to get last available log position", e);
        }
    }

    private static Predicate<Scn> isLessThanOrEqualTo(Scn storedOffset) {
        return scn -> scn.compareTo(storedOffset) <= 0;
    }

    /**
     * Oracle table identifiers carry the CDB/PDB name as the catalog, but a query always executes
     * inside a single pluggable database and cannot qualify a table with it. The catalog is dropped
     * here so that every caller gets {@code "schema"."table"} without stripping it beforehand.
     */
    @Override
    public String quotedTableIdString(TableId tableId) {
        return super.quotedTableIdString(new TableId(null, tableId.schema(), tableId.table()));
    }

    @Override
    public String buildSelectWithRowLimits(TableId tableId,
                                           int limit,
                                           String projection,
                                           Optional<String> condition,
                                           Optional<String> additionalCondition,
                                           String orderBy,
                                           Optional<String> tableAlias) {
        final StringBuilder sql = new StringBuilder("SELECT ");
        sql
                .append(projection)
                .append(" FROM ");
        sql.append(quotedTableIdString(tableId));
        tableAlias.ifPresent(alias -> sql.append(' ').append(alias));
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
        if (getOracleVersion().getMajor() < 12) {
            sql
                    .insert(0, " SELECT * FROM (")
                    .append(" ORDER BY ")
                    .append(orderBy)
                    .append(")")
                    .append(" WHERE ROWNUM <=")
                    .append(limit);
        }
        else {
            sql
                    .append(" ORDER BY ")
                    .append(orderBy)
                    .append(" FETCH NEXT ")
                    .append(limit)
                    .append(" ROWS ONLY");
        }
        return sql.toString();
    }

    @Override
    public String buildSelectPrimaryKeyBoundaries(TableId tableId, long size, String projection, String orderBy, String condition) {
        // Oracle 11g and earlier
        if (getOracleVersion().getMajor() < 12) {
            StringBuilder innerSql = new StringBuilder("SELECT ")
                    .append(projection)
                    .append(", ROWNUM AS RNUM FROM (SELECT ")
                    .append(projection)
                    .append(" FROM ")
                    .append(quotedTableIdString(tableId));
            if (!Strings.isNullOrBlank(condition)) {
                innerSql.append(" WHERE ").append(condition);
            }
            innerSql.append(" ORDER BY ").append(orderBy).append(")");
            // Target row index corresponds to OFFSET size FETCH NEXT 1 (1-based index)
            long targetRow = size + 1;
            return new StringBuilder("SELECT ")
                    .append(projection)
                    .append(" FROM (")
                    .append(innerSql)
                    .append(") WHERE RNUM = ")
                    .append(targetRow)
                    .toString();
        }
        // Oracle 12c+
        StringBuilder sql = new StringBuilder("SELECT ")
                .append(projection)
                .append(" FROM ")
                .append(quotedTableIdString(tableId));
        if (!Strings.isNullOrBlank(condition)) {
            sql.append(" WHERE ")
                    .append(condition);
        }
        return sql
                .append(" ORDER BY ")
                .append(orderBy)
                .append(" OFFSET ").append(size)
                .append(" ROWS FETCH NEXT 1 ROWS ONLY")
                .toString();
    }

    public static String connectionString(JdbcConfiguration config) {
        return config.getString(URL) != null ? config.getString(URL)
                : ConnectorAdapter.parse(config.getString("connection.adapter")).getConnectionUrl();
    }

    private static ConnectionFactory resolveConnectionFactory(JdbcConfiguration config) {
        return JdbcConnection.patternBasedFactory(connectionString(config));
    }

    /**
     * Determine whether the Oracle server has the archive log enabled.
     *
     * @return {@code true} if the server's {@code LOG_MODE} is set to {@code ARCHIVELOG}, or {@code false} otherwise
     */
    protected boolean isArchiveLogMode() {
        try {
            final String mode = queryAndMap("SELECT LOG_MODE FROM V$DATABASE", rs -> rs.next() ? rs.getString(1) : "");
            LOGGER.debug("LOG_MODE={}", mode);
            return "ARCHIVELOG".equalsIgnoreCase(mode);
        }
        catch (SQLException e) {
            throw new DebeziumException("Unexpected error while connecting to Oracle and looking at LOG_MODE mode: ", e);
        }
    }

    /**
     * Resolve a system change number to a timestamp, return value is in database timezone.
     *
     * The SCN to TIMESTAMP mapping is only retained for the duration of the flashback query area.
     * This means that eventually the mapping between these values are no longer kept by Oracle
     * and making a call with a SCN value that has aged out will result in an ORA-08181 error.
     * This function explicitly checks for this use case and if a ORA-08181 error is thrown, it is
     * therefore treated as if a value does not exist returning an empty optional value.
     *
     * @param scn the system change number, must not be {@code null}
     * @return an optional timestamp when the system change number occurred
     * @throws SQLException if a database exception occurred
     */
    public Optional<Instant> getScnToTimestamp(Scn scn) throws SQLException {
        try {
            return queryAndMap("SELECT scn_to_timestamp('" + scn + "') FROM DUAL", rs -> rs.next()
                    ? Optional.of(rs.getTimestamp(1).toInstant())
                    : Optional.empty());
        }
        catch (SQLException e) {
            if (e.getMessage().startsWith("ORA-08181")) {
                // ORA-08181 specified number is not a valid system change number
                // This happens when the SCN provided is outside the flashback area range
                // This should be treated as a value is not available rather than an error
                return Optional.empty();
            }
            // Any other SQLException should be thrown
            throw e;
        }
    }

    public Scn getScnAdjustedByTime(Scn scn, Duration adjustment) throws SQLException {
        try {
            final String result = prepareQueryAndMap(
                    "SELECT timestamp_to_scn(scn_to_timestamp(?) - (? / 86400000)) FROM DUAL",
                    st -> {
                        st.setString(1, scn.toString());
                        st.setLong(2, adjustment.toMillis());
                    },
                    singleResultMapper(rs -> rs.getString(1), "Failed to get adjusted SCN from: " + scn));
            return Scn.valueOf(result);
        }
        catch (SQLException e) {
            if (e.getErrorCode() == 8181 || e.getErrorCode() == 8180) {
                // This happens when the SCN provided is outside the flashback/undo area
                return Scn.NULL;
            }
            throw e;
        }
    }

    /**
     * Get the database system time in the database system's time zone.
     *
     * @return the database system time
     * @throws SQLException if a database exception occurred
     */
    public OffsetDateTime getDatabaseSystemTime() throws SQLException {
        return singleOptionalValue("SELECT SYSTIMESTAMP FROM DUAL", rs -> rs.getObject(1, OffsetDateTime.class));
    }

    /**
     * Determines whether this connection is to an Oracle Autonomous Database (OA), i.e. one of the
     * managed cloud services (Autonomous Transaction Processing, Data Warehouse, or JSON Database).
     * On such deployments Oracle owns and hides parts of the data dictionary — notably the archive
     * log destination views — so logic that resolves a physical archive destination cannot work.
     *
     * @return {@code true} when connected to an Autonomous Database, {@code false} otherwise
     */
    public boolean isAutonomous() {
        try {
            // CLOUD_SERVICE is set only on Autonomous Database; its values are OLTP (ATP), DWCS (ADW)
            // and JDCS (AJD). It is null/absent on self-managed Oracle.
            final String cloudService = singleOptionalValue(
                    "SELECT SYS_CONTEXT('USERENV', 'CLOUD_SERVICE') FROM DUAL",
                    rs -> rs.getString(1));
            return "OLTP".equals(cloudService) || "DWCS".equals(cloudService) || "JDCS".equals(cloudService);
        }
        catch (SQLException e) {
            return false;
        }
    }

    public boolean isArchiveLogDestinationValid(String archiveDestinationName) throws SQLException {
        return prepareQueryAndMap("SELECT STATUS, TYPE FROM V$ARCHIVE_DEST_STATUS WHERE DEST_NAME=?",
                st -> st.setString(1, archiveDestinationName),
                rs -> {
                    if (!rs.next()) {
                        throw new DebeziumException(
                                String.format("Archive log destination name '%s' is unknown to Oracle",
                                        archiveDestinationName));
                    }
                    return "VALID".equals(rs.getString("STATUS")) && "LOCAL".equals(rs.getString("TYPE"));
                });
    }

    public boolean isOnlyOneArchiveLogDestinationValid() throws SQLException {
        return queryAndMap("SELECT COUNT(1) FROM V$ARCHIVE_DEST_STATUS WHERE STATUS='VALID' AND TYPE='LOCAL'",
                rs -> {
                    if (!rs.next()) {
                        throw new DebeziumException("Unable to resolve number of archive log destinations");
                    }
                    return rs.getLong(1) == 1L;
                });
    }

    @Override
    protected OracleRelationalMetadataFactory metadataFactory() {
        return OracleRelationalMetadataFactory.INSTANCE;
    }

    @Override
    protected Optional<ColumnEditor> readTableColumn(ResultSet columnMetadata, TableId tableId, ColumnNameFilter columnFilter) throws SQLException {
        final Optional<ColumnEditor> column = super.readTableColumn(columnMetadata, tableId, columnFilter);
        if (column.isPresent() && isOctetLengthType(column.get().typeName())) {
            // The driver reports DATA_LENGTH, the maximum length in bytes, as CHAR_OCTET_LENGTH. The column
            // size is the length in characters for CHAR semantics and national character types.
            final int octetLength = columnMetadata.getInt(16);
            if (!columnMetadata.wasNull() && octetLength > 0 && column.get() instanceof OracleColumnEditor editor) {
                editor.octetLength(octetLength);
            }
        }
        return column;
    }

    private static boolean isOctetLengthType(String typeName) {
        return "VARCHAR2".equals(typeName) || "NVARCHAR2".equals(typeName);
    }

    @Override
    protected ColumnEditor overrideColumn(ColumnEditor column) {
        // This allows the column state to be overridden before default-value resolution so that the
        // output of the default value is within the same precision as that of the column values.
        if (OracleTypes.TIMESTAMP == column.jdbcType()) {
            column.length(column.scale().orElse(Column.UNSET_INT_VALUE)).scale(null);
        }
        else if (OracleTypes.NUMBER == column.jdbcType()) {
            column.scale().filter(s -> s == ORACLE_UNSET_SCALE).ifPresent(s -> column.scale(null));
        }
        return column;
    }

    /**
     * An exception that indicates the operation failed because the table is not a relational table.
     */
    public static class NonRelationalTableException extends DebeziumException {
        public NonRelationalTableException(String message) {
            super(message);
        }
    }

    @Override
    public Optional<Boolean> nullsSortLast() {
        // "NULLS LAST is the default for ascending order"
        // https://docs.oracle.com/en/database/oracle/oracle-database/19/sqlrf/SELECT.html
        return Optional.of(true);
    }

    @Override
    public Object getColumnValue(ResultSet rs, int columnIndex, Column column, Table table) throws SQLException {
        if (column.jdbcType() == OracleTypes.JSON || "JSON".equals(column.typeName())) {
            return rs.getObject(columnIndex, OracleJsonObject.class);
        }
        if ("DATE".equalsIgnoreCase(column.typeName())) {
            // The driver maps DATE columns to java.sql.Timestamp, which is bound to the hybrid
            // Julian/Gregorian calendar; that drops the era of BC values and day-shifts dates that
            // precede the Gregorian cut-over in 1582, so fetch such columns as LocalDateTime.
            try {
                return rs.getObject(columnIndex, LocalDateTime.class);
            }
            catch (SQLException e) {
                // ORA-17132: Invalid conversion requested
                if (e.getErrorCode() == 17132 && isZeroDate(rs, columnIndex, e)) {
                    // Zero dates written by OCI clients have no java.time representation; treat these as
                    // an absent value so that the null, column default or fallback rules apply.
                    ZERO_DATE_LOGGER.warn("Column '{}' in table '{}' contains a zero date (0000-00-00), which is emitted as an absent value.",
                            column.name(), table != null ? table.id() : null);
                    return null;
                }
                throw e;
            }
        }
        return super.getColumnValue(rs, columnIndex, column, table);
    }

    /**
     * Re-reads the column's raw bytes to check whether the value is a zero date. If the re-read fails, the
     * supplied conversion failure is rethrown, with the re-read failure added as a suppressed exception.
     */
    private static boolean isZeroDate(ResultSet rs, int columnIndex, SQLException conversionFailure) throws SQLException {
        try {
            return OracleZeroDates.isZeroDate(rs.getBytes(columnIndex));
        }
        catch (SQLException e) {
            conversionFailure.addSuppressed(e);
            throw conversionFailure;
        }
    }

    @Override
    public boolean reselectColumns(Table table, List<String> columns, List<String> keyColumns, List<Object> keyValues, Struct source,
                                   ResultSetConsumer resultConsumer)
            throws SQLException {
        if (source != null) {
            final String commitScn = source.getString(SourceInfo.COMMIT_SCN_KEY);
            if (!Strings.isNullOrEmpty(commitScn)) {
                final String query = String.format("SELECT %s FROM (SELECT * FROM %s AS OF SCN ?) WHERE %s",
                        columns.stream().map(this::quoteIdentifier).collect(Collectors.joining(",")),
                        quotedTableIdString(table.id()),
                        keyColumns.stream().map(this::quoteIdentifier).map(key -> key + "=?").collect(Collectors.joining(" AND ")));
                final List<Object> bindValues = new ArrayList<>(keyValues.size() + 1);
                bindValues.add(commitScn);
                bindValues.addAll(keyValues);
                try {
                    return reselectColumns(query, table.id(), columns, bindValues, resultConsumer);
                }
                catch (Exception e) {
                    if (shouldReselectFallbackToNonFlashbackQuery(e)) {
                        LOGGER.warn("Failed to re-select row for table {} and key columns {} with values {}. " +
                                "Trying to perform re-selection without flashback.", table.id(), keyColumns, keyValues);
                    }
                    else {
                        throw e;
                    }
                }
            }
        }

        final String query = String.format("SELECT %s FROM %s WHERE %s",
                columns.stream().map(this::quoteIdentifier).collect(Collectors.joining(",")),
                quotedTableIdString(table.id()),
                keyColumns.stream().map(this::quoteIdentifier).map(key -> key + "=?").collect(Collectors.joining(" AND ")));

        return reselectColumns(query, table.id(), columns, keyValues, resultConsumer);
    }

    /**
     * Reads columns of the row with the given {@code ROWID}, as the table was at the given system change number.
     *
     * @param table the table, should not be {@code null}
     * @param columns the names of the columns to read, should not be {@code null}
     * @param rowId the row's {@code ROWID}, should not be {@code null}
     * @param scn the system change number to read the row at, should not be {@code null}
     * @param resultConsumer receives the result set positioned on the row, should not be {@code null}
     * @return {@code true} if the row was found
     * @throws SQLException if a database exception occurred
     */
    public boolean reselectColumnsByRowId(Table table, List<String> columns, String rowId, Scn scn, ResultSetConsumer resultConsumer)
            throws SQLException {
        final String query = String.format("SELECT %s FROM %s AS OF SCN ? WHERE ROWID = ?",
                columns.stream().map(this::quoteIdentifier).collect(Collectors.joining(",")),
                quotedTableIdString(table.id()));
        return reselectColumns(query, table.id(), columns, List.of(scn.toString(), rowId), resultConsumer);
    }

    private static final Set<Integer> ORACLE_RESELECT_ERROR_CODE_FALLBACK = Set.of(
            1555, // About flashback area error with an aged SCN
            1466); // About table structure has changed since flashback SCN

    private static final Set<String> ORACLE_RESELECT_ERROR_PREFIX_FALLBACK = Set.of(
            "ORA-01555",
            "ORA-01466");

    static boolean shouldReselectFallbackToNonFlashbackQuery(Exception exception) {
        SQLException sqlException = null;
        Throwable cause = exception;
        while (cause != null) {
            if (cause instanceof SQLException) {
                sqlException = (SQLException) cause;
                break;
            }
            if (cause.getCause() == cause) {
                break;
            }
            cause = cause.getCause();
        }
        if (sqlException == null) {
            return false;
        }
        if (ORACLE_RESELECT_ERROR_CODE_FALLBACK.contains(sqlException.getErrorCode())) {
            return true;
        }
        final String message = sqlException.getMessage();
        return message != null && ORACLE_RESELECT_ERROR_PREFIX_FALLBACK.stream().anyMatch(message::startsWith);
    }

    /**
     * Get the incarnation of the database, which changes when the database is opened with {@code RESETLOGS}. It is read
     * once for each database session.
     *
     * @return the {@code RESETLOGS_CHANGE#} and {@code RESETLOGS_TIME} of the database
     * @throws SQLException if a database exception occurred
     */
    public synchronized String getDatabaseIncarnation() throws SQLException {
        // A lost session is replaced here, which clears the value of the previous one
        connection();
        if (databaseIncarnation == null) {
            databaseIncarnation = queryAndMap(
                    "SELECT RESETLOGS_CHANGE# || ':' || TO_CHAR(RESETLOGS_TIME, 'YYYY-MM-DD HH24:MI:SS') FROM V$DATABASE",
                    rs -> rs.next() ? rs.getString(1) : null);
        }
        return databaseIncarnation;
    }

    /**
     * The incarnation of a pluggable database, which changes when the pluggable database is flashed back or
     * recovered to a point in time and opened with {@code RESETLOGS}. The incarnation of the database does not.
     *
     * @param id the number and the begin time of the incarnation
     * @param startScn the SCN where the incarnation starts, {@code null} for the incarnation 0, which was never
     *                 opened with {@code RESETLOGS} on its own
     */
    public record PdbIncarnation(String id, Scn startScn) {

        /**
         * @param databaseIncarnation the incarnation of the database
         * @return the incarnation of the database together with this one
         */
        public String appendTo(String databaseIncarnation) {
            return databaseIncarnation + "/" + id;
        }
    }

    /**
     * Get the current incarnation of the pluggable database that the session is in. It is not kept, a flashback of the
     * pluggable database does not end the sessions of the root container.
     *
     * @return the incarnation, or {@code null} if it is not known, because the session is not in a pluggable database,
     *         the user cannot read {@code V$PDB_INCARNATION} or the view does not report where the incarnation starts
     * @throws SQLException if a database exception occurred
     */
    public PdbIncarnation getPdbIncarnation() throws SQLException {
        // In the root container the view reports the root, so only a row of a pluggable database is accepted
        final String query = "SELECT PDB_INCARNATION#, TO_CHAR(BEGIN_RESETLOGS_TIME, 'YYYY-MM-DD HH24:MI:SS'), BEGIN_RESETLOGS_SCN "
                + "FROM V$PDB_INCARNATION WHERE STATUS = 'CURRENT' "
                + "AND CON_ID = SYS_CONTEXT('USERENV', 'CON_ID') AND SYS_CONTEXT('USERENV', 'CON_ID') > 1";
        try {
            return queryAndMap(query, rs -> {
                if (!rs.next()) {
                    return null;
                }
                final long number = rs.getLong(1);
                final String beginTime = rs.getString(2);
                final String startScn = rs.getString(3);
                if (number > 0 && startScn == null) {
                    return null;
                }
                final PdbIncarnation incarnation = new PdbIncarnation(number + ":" + beginTime,
                        number == 0 ? null : Scn.valueOf(startScn));
                return rs.next() ? null : incarnation;
            });
        }
        catch (SQLException e) {
            // ORA-00942, ORA-01031 and ORA-41900, the user has no access to the view
            if (e.getErrorCode() == 942 || e.getErrorCode() == 1031 || e.getErrorCode() == 41900) {
                return null;
            }
            throw e;
        }
    }

    /**
     * Get the incarnation that is recorded with a table that this session reads.
     *
     * @return the incarnation of the database, with that of the pluggable database if one is used, or {@code null} if
     *         that one is not known
     */
    private String getTableIncarnation() throws SQLException {
        final String incarnation = getDatabaseIncarnation();
        if (Strings.isNullOrBlank(pdbName)) {
            return incarnation;
        }
        final PdbIncarnation pdbIncarnation = getPdbIncarnation();
        return pdbIncarnation == null ? null : pdbIncarnation.appendTo(incarnation);
    }

    @Override
    protected Map<TableId, List<Attribute>> getAttributeDetails(TableId tableId, String tableType) {
        final Map<TableId, List<Attribute>> results = new HashMap<>();
        try {
            getDatabaseObjectDetails(tableId, tableType, (objectId, dataObjectId) -> {
                LOGGER.info("\tRegistering '{}' attributes: object_id={}, data_object_id={}", tableId, objectId, dataObjectId);
                final List<Attribute> attributes = new ArrayList<>();
                attributes.add(Attribute.editor().name(OracleDatabaseSchema.ATTRIBUTE_OBJECT_ID).value(objectId).create());
                attributes.add(Attribute.editor().name(OracleDatabaseSchema.ATTRIBUTE_DATA_OBJECT_ID).value(dataObjectId).create());
                results.put(tableId, attributes);
            });
            if (recordColumnOrder && results.containsKey(tableId)) {
                results.get(tableId).add(OracleDatabaseSchema.columnOrderAttribute(isColumnOrderOfSegment(tableId)));
                final String incarnation = getTableIncarnation();
                if (incarnation != null) {
                    results.get(tableId).add(Attribute.editor().name(OracleDatabaseSchema.ATTRIBUTE_OBJECT_ID_INCARNATION)
                            .value(incarnation).create());
                }
            }
            return results;
        }
        catch (SQLException e) {
            throw new DebeziumException("Failed to get table attributes for table: " + tableId, e);
        }
    }

    @SuppressWarnings("resource")
    private void getDatabaseObjectDetails(TableId tableId, String tableType, ObjectIdentifierConsumer consumer) throws SQLException {
        final String query = "SELECT OBJECT_ID, DATA_OBJECT_ID FROM ALL_OBJECTS WHERE OBJECT_NAME=? AND OWNER=? AND OBJECT_TYPE=?";
        prepareQuery(query, List.of(tableId.table(), tableId.schema(), tableType), (params, rs) -> {
            if (!rs.next()) {
                throw new SQLException("Query '" + query + "' returned no results.");
            }
            consumer.apply(rs.getLong(1), rs.getLong(2));
        });
    }

    /**
     * Checks in the catalog whether every column of the table has the same number in the segment as its position in the
     * table, which is not the case with unused, invisible, hidden or virtual columns.
     */
    public boolean isColumnOrderOfSegment(TableId tableId) throws SQLException {
        return prepareQueryAndMap(
                "SELECT COUNT(*) FROM ALL_TAB_COLS c WHERE NVL(c.COLUMN_ID, 0) <> NVL(c.SEGMENT_COLUMN_ID, 0) "
                        + "AND c.OWNER=? AND c.TABLE_NAME=?",
                ps -> {
                    ps.setString(1, tableId.schema());
                    ps.setString(2, tableId.table());
                }, rs -> rs.next() && rs.getLong(1) == 0);
    }

    public Long getTableObjectId(TableId tableId) throws SQLException {
        return prepareQueryAndMap(
                "SELECT OBJECT_ID FROM ALL_OBJECTS WHERE OBJECT_TYPE='TABLE' AND OWNER=? AND OBJECT_NAME=?",
                ps -> {
                    ps.setString(1, tableId.schema());
                    ps.setString(2, tableId.table());
                }, rs -> rs.next() ? rs.getLong(1) : null);
    }

    public Long getTableDataObjectId(TableId tableId) throws SQLException {
        return prepareQueryAndMap(
                "SELECT DATA_OBJECT_ID FROM ALL_OBJECTS WHERE OBJECT_TYPE='TABLE' AND OWNER=? AND OBJECT_NAME=?",
                ps -> {
                    ps.setString(1, tableId.schema());
                    ps.setString(2, tableId.table());
                }, rs -> rs.next() ? rs.getLong(1) : null);
    }

    /**
     * Resolves the table identifier of a table object from the database catalog.
     * <p>
     * The lookup reads {@code DBA_OBJECTS} rather than {@code ALL_OBJECTS}, because the latter only lists objects
     * the connector user can access and omits {@code SYS}-owned tables, which are exactly the non-captured tables
     * this lookup must be able to name.
     *
     * @param catalogName the catalog name to assign to the resolved identifier, may be {@code null}
     * @param objectId the table's object id
     * @param dataObjectId the table's data object id
     * @return the resolved table identifier, or {@code null} if no table matches both ids or the lookup failed
     */
    public TableId getTableIdByObjectId(String catalogName, long objectId, long dataObjectId) {
        try {
            return prepareQueryAndMap(
                    "SELECT OWNER, OBJECT_NAME FROM DBA_OBJECTS WHERE OBJECT_TYPE='TABLE' AND OBJECT_ID=? AND DATA_OBJECT_ID=?",
                    ps -> {
                        ps.setLong(1, objectId);
                        ps.setLong(2, dataObjectId);
                    }, rs -> rs.next() ? new TableId(catalogName, rs.getString(1), rs.getString(2)) : null);
        }
        catch (SQLException e) {
            LOGGER.error("Failed to resolve table id from object id {} and data object id {}", objectId, dataObjectId, e);
            return null;
        }
    }

    /**
     * Get the database character set used for {@code VARCHAR2}, {@code CHAR}, and {@code CLOB} data types.
     *
     * This method queries the {@code NLS_CHARACTERSET} database parameter and returns the corresponding
     * {@link CharacterSet}.
     *
     * @return the database character set
     */
    public CharacterSet getDatabaseCharacterSet() {
        final String query = "SELECT NLS_CHARSET_ID(VALUE) FROM NLS_DATABASE_PARAMETERS WHERE PARAMETER = 'NLS_CHARACTERSET'";
        try {
            final Integer charsetId = queryAndMap(query, rs -> {
                if (rs.next()) {
                    return rs.getInt(1);
                }
                return null;
            });
            if (charsetId != null) {
                return CharacterSet.make(charsetId);
            }
            throw new SQLException("Failed to resolve Oracle's NLS_CHARACTERSET property");
        }
        catch (SQLException e) {
            throw new DebeziumException("Failed to resolve Oracle's NLS_CHARACTERSET property", e);
        }
    }

    /**
     * Get the nationalized character set used for {@code NVARCHAR} and {@code NCHAR} data types.
     *
     * This method will lazily fetch the nationalized character set once per runtime. This is because
     * the nationalized character set must be set only at database creation, and therefore it is fine to
     * lazily query this when needed the first time and cache the value.
     *
     * <a href="https://docs.oracle.com/en/database/oracle/oracle-database/19/sqlrf/Data-Types.html#GUID-FE15E51B-52C6-45D7-9883-4DF47716A17D">NCHAR</a>
     * <a href="https://docs.oracle.com/en/database/oracle/oracle-database/19/sqlrf/Data-Types.html#GUID-CC15FC97-BE94-4FA4-994A-6DDF7F1A9904">NVARCHAR2</a>
     *
     * @return the character set, can only be {@code AL16UTF16} or {@code UTF8}.
     */
    public CharacterSet getNationalCharacterSet() {
        final String query = "select VALUE from NLS_DATABASE_PARAMETERS where PARAMETER = 'NLS_NCHAR_CHARACTERSET'";
        try {
            final String nlsCharacterSet = queryAndMap(query, rs -> {
                if (rs.next()) {
                    return rs.getString(1);
                }
                return null;
            });
            if (nlsCharacterSet != null) {
                switch (nlsCharacterSet) {
                    case "AL16UTF16":
                        return CharacterSet.make(CharacterSet.AL16UTF16_CHARSET);
                    case "UTF8":
                        return CharacterSet.make(CharacterSet.UTF8_CHARSET);
                }
            }
            throw new SQLException("An unexpected NLS_NCHAR_CHARACTERSET detected: " + nlsCharacterSet);
        }
        catch (SQLException e) {
            throw new DebeziumException("Failed to resolve Oracle's NLS_NCHAR_CHARACTERSET property", e);
        }
    }

    public void removeAllLogFilesFromLogMinerSession() throws SQLException {
        final Set<String> fileNames = queryAndMap("SELECT FILENAME AS NAME FROM V$LOGMNR_LOGS", rs -> {
            final Set<String> results = new HashSet<>();
            while (rs.next()) {
                results.add(rs.getString(1));
            }
            return results;
        });

        for (String fileName : fileNames) {
            LOGGER.debug("Removing file {} from LogMiner mining session.", fileName);
            final String sql = "BEGIN SYS.DBMS_LOGMNR.REMOVE_LOGFILE(LOGFILENAME => '" + fileName + "');END;";
            try (CallableStatement statement = connection(false).prepareCall(sql)) {
                statement.execute();
            }
        }
    }

    public RedoThreadState getRedoThreadState() throws SQLException {
        final String query = "SELECT * FROM V$THREAD";
        try {
            return queryAndMap(query, rs -> {
                RedoThreadState.Builder builder = RedoThreadState.builder();
                while (rs.next()) {
                    // While this field should never be NULL, the database metadata allows it
                    final int threadId = rs.getInt("THREAD#");
                    if (!rs.wasNull()) {
                        // Redo threads that are marked PRIVATE are used solely for instance recovery, and
                        // therefore should be ignored by Debezium.
                        if ("PRIVATE".equals(rs.getString("ENABLED"))) {
                            LOGGER.trace("Redo thread {} is marked private, excluded.", threadId);
                            continue;
                        }
                        RedoThreadState.RedoThread.Builder threadBuilder = builder.thread()
                                .threadId(threadId)
                                .status(rs.getString("STATUS"))
                                .enabled(rs.getString("ENABLED"))
                                .logGroups(rs.getLong("GROUPS"))
                                .instanceName(rs.getString("INSTANCE"))
                                .openTime(readTimestampAsInstant(rs, "OPEN_TIME"))
                                .currentGroupNumber(rs.getLong("CURRENT_GROUP#"))
                                .currentSequenceNumber(rs.getLong("SEQUENCE#"))
                                .checkpointScn(readScnColumnAsScn(rs, "CHECKPOINT_CHANGE#"))
                                .checkpointTime(readTimestampAsInstant(rs, "CHECKPOINT_TIME"))
                                .enabledScn(readScnColumnAsScn(rs, "ENABLE_CHANGE#"))
                                .enabledTime(readTimestampAsInstant(rs, "ENABLE_TIME"))
                                .disabledScn(readScnColumnAsScn(rs, "DISABLE_CHANGE#"))
                                .disabledTime(readTimestampAsInstant(rs, "DISABLE_TIME"));
                        if (getOracleVersion().getMajor() >= 11) {
                            threadBuilder = threadBuilder.lastRedoSequenceNumber(rs.getLong("LAST_REDO_SEQUENCE#"))
                                    .lastRedoBlock(rs.getLong("LAST_REDO_BLOCK"))
                                    .lastRedoScn(readScnColumnAsScn(rs, "LAST_REDO_CHANGE#"))
                                    .lastRedoTime(readTimestampAsInstant(rs, "LAST_REDO_TIME"));
                        }
                        if (getOracleVersion().getMajor() >= 12) {
                            threadBuilder = threadBuilder.conId(rs.getLong("CON_ID"));
                        }
                        builder = threadBuilder.build();
                    }
                }
                return builder.build();
            });
        }
        catch (SQLException e) {
            throw new DebeziumException("Failed to read the Oracle database redo thread state", e);
        }
    }

    public List<String> getSQLKeywords() {
        try {
            return Arrays.asList(connection().getMetaData().getSQLKeywords().split(","));
        }
        catch (SQLException e) {
            LOGGER.debug("Failed to acquire SQL keywords from JDBC driver.", e);
            return Collections.emptyList();
        }
    }

    /**
     * Reads the database settings that affect how string data is interpreted from the database that the
     * connector captures. The character sets, {@code MAX_STRING_SIZE} and {@code NLS_LENGTH_SEMANTICS} can
     * differ between containers, so when a pluggable database is configured the session is switched to it
     * for the read and then switched back to the container it was in.
     *
     * @param connectorConfig the connector configuration, should never be {@code null}
     * @return the database settings
     */
    public OracleDatabaseSettings readDatabaseSettings(OracleConnectorConfig connectorConfig) {
        final String pdbName = connectorConfig.getPdbName();
        final String previousContainer = Strings.isNullOrBlank(pdbName) ? null : getCurrentContainerName();
        final boolean switchContainer = previousContainer != null && !previousContainer.equalsIgnoreCase(pdbName);
        if (switchContainer) {
            setSessionToPdb(pdbName);
        }
        try {
            final OracleDatabaseSettings settings = new OracleDatabaseSettings(
                    getDatabaseCharacterSet(),
                    getNationalCharacterSet(),
                    hasExtendedStringSupport(),
                    hasCharLengthSemantics());
            LOGGER.info("Database settings: {}", settings);
            return settings;
        }
        finally {
            if (switchContainer) {
                setContainerAs(previousContainer);
            }
        }
    }

    private String getCurrentContainerName() {
        try {
            return queryAndMap("SELECT SYS_CONTEXT('USERENV', 'CON_NAME') FROM DUAL", rs -> rs.next() ? rs.getString(1) : null);
        }
        catch (SQLException e) {
            throw new DebeziumException("Failed to resolve the current container name", e);
        }
    }

    private boolean hasExtendedStringSupport() {
        try {
            final String value = Strings.defaultIfBlank(getDatabaseParameterValue("MAX_STRING_SIZE"), "STANDARD");
            return "EXTENDED".equals(value);
        }
        catch (Exception e) {
            LOGGER.warn("Failed to check MAX_STRING_SIZE status, defaulting to STANDARD.", e);
            return false;
        }
    }

    private boolean hasCharLengthSemantics() {
        try {
            final String value = Strings.defaultIfBlank(getDatabaseParameterValue("NLS_LENGTH_SEMANTICS"), "BYTE");
            return "CHAR".equalsIgnoreCase(value);
        }
        catch (Exception e) {
            LOGGER.warn("Failed to check NLS_LENGTH_SEMANTICS, defaulting to BYTE.", e);
            return false;
        }
    }

    public String getDatabaseParameterValue(String parameterName) throws SQLException {
        final String query = "SELECT VALUE FROM V$PARAMETER WHERE UPPER(NAME) = UPPER(?)";
        return prepareQueryAndMap(query, ps -> ps.setString(1, parameterName), rs -> rs.next() ? rs.getString(1) : null);
    }

    private static Scn readScnColumnAsScn(ResultSet rs, String columnName) throws SQLException {
        final String value = rs.getString(columnName);
        return Strings.isNullOrEmpty(value) ? Scn.NULL : Scn.valueOf(value);
    }

    private static Instant readTimestampAsInstant(ResultSet rs, String columnName) throws SQLException {
        final Timestamp value = rs.getTimestamp(columnName);
        return value == null ? null : value.toInstant();
    }

    @FunctionalInterface
    interface ObjectIdentifierConsumer {
        void apply(Long objectId, Long dataObjectId);
    }

    @Override
    public <T extends DataCollectionId> ChunkQueryBuilder<T> chunkQueryBuilder(RelationalDatabaseConnectorConfig connectorConfig) {
        return new OraclePhysicalRowIdentifierChunkQueryBuilder<>(connectorConfig, this);
    }

    @Override
    public OptionalLong readRowCountEstimate(TableId tableId) {
        // all_tables.num_rows is populated by the optimizer statistics (DBMS_STATS/ANALYZE); it is null when no stats
        // have been gathered. Best-effort and only used by incremental snapshots when no row filter is present.
        final String query = "SELECT num_rows FROM all_tables WHERE owner = ? AND table_name = ?";
        try {
            return prepareQueryAndMap(query,
                    statement -> {
                        statement.setString(1, tableId.schema());
                        statement.setString(2, tableId.table());
                    },
                    rs -> {
                        if (rs.next()) {
                            final long estimate = rs.getLong(1);
                            return rs.wasNull() ? OptionalLong.empty() : OptionalLong.of(estimate);
                        }
                        return OptionalLong.empty();
                    });
        }
        catch (SQLException e) {
            LOGGER.warn("Unable to read row count estimate for table '{}' from all_tables; incremental snapshot will fall back to an exact count", tableId, e);
            return OptionalLong.empty();
        }
    }

}
