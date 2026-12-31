/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer;

import static io.debezium.config.CommonConnectorConfig.SIGNAL_DATA_COLLECTION;
import static io.debezium.connector.oracle.OracleConnectorConfig.LOB_ENABLED;
import static io.debezium.connector.oracle.OracleConnectorConfig.LOG_MINING_BUFFER_TYPE;
import static io.debezium.connector.oracle.OracleConnectorConfig.LOG_MINING_INCLUDE_INTERNAL_EVENTS;
import static io.debezium.connector.oracle.OracleConnectorConfig.LOG_MINING_QUERY_FILTER_MODE;
import static io.debezium.connector.oracle.OracleConnectorConfig.LOG_MINING_USERNAME_EXCLUDE_LIST;
import static io.debezium.connector.oracle.OracleConnectorConfig.LOG_MINING_USERNAME_INCLUDE_LIST;
import static io.debezium.connector.oracle.OracleConnectorConfig.PDB_NAME;
import static io.debezium.connector.oracle.logminer.buffered.BufferedLogMinerQueryBuilder.IN_CLAUSE_MAX_ELEMENTS;
import static io.debezium.relational.HistorizedRelationalDatabaseConnectorConfig.STORE_ONLY_CAPTURED_TABLES_DDL;
import static io.debezium.relational.RelationalDatabaseConnectorConfig.SCHEMA_EXCLUDE_LIST;
import static io.debezium.relational.RelationalDatabaseConnectorConfig.SCHEMA_INCLUDE_LIST;
import static io.debezium.relational.RelationalDatabaseConnectorConfig.TABLE_EXCLUDE_LIST;
import static io.debezium.relational.RelationalDatabaseConnectorConfig.TABLE_INCLUDE_LIST;
import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import org.junit.jupiter.api.Test;

import io.debezium.config.Configuration;
import io.debezium.config.Field;
import io.debezium.connector.oracle.OracleConnectorConfig;
import io.debezium.connector.oracle.OracleConnectorConfig.LogMiningQueryFilterMode;
import io.debezium.connector.oracle.OracleConnectorConfig.LogMiningStrategy;
import io.debezium.connector.oracle.junit.SkipWhenAdapterNameIsNot;
import io.debezium.connector.oracle.logminer.buffered.BufferedLogMinerQueryBuilder;
import io.debezium.connector.oracle.logminer.unbuffered.UnbufferedLogMinerQueryBuilder;
import io.debezium.connector.oracle.util.TestHelper;
import io.debezium.doc.FixFor;
import io.debezium.relational.TableId;
import io.debezium.util.Strings;

/**
 * Unit tests for {@link LogMinerQueryBuilder} implementations.
 *
 * @author Chris Cranford
 */
@SkipWhenAdapterNameIsNot(value = SkipWhenAdapterNameIsNot.AdapterName.ANY_LOGMINER)
public class LogMinerQueryBuilderTest {

    @Test
    void testLogMinerQueryFilterNone() {
        testLogMinerQueryFilterMode(LogMiningQueryFilterMode.NONE);
    }

    @Test
    void testLogMinerQueryFilterIn() {
        testLogMinerQueryFilterMode(LogMiningQueryFilterMode.IN);
    }

    @Test
    void testLogMinerQueryFilterRegEx() {
        testLogMinerQueryFilterMode(LogMiningQueryFilterMode.REGEX);
    }

    @Test
    @FixFor("DBZ-5648")
    public void testLogMinerQueryWithLobDisabled() {
        assertQuery(TestHelper.defaultConfig().build());
        assertQuery(TestHelper.defaultConfig().with(PDB_NAME, "").build());
    }

    @Test
    @FixFor("DBZ-7473")
    public void testLogMinerQueryWithLobDisabledAndPersistentBuffer() {
        assertQuery(TestHelper.defaultConfig().with(LOG_MINING_BUFFER_TYPE, OracleConnectorConfig.LogMiningBufferType.INFINISPAN_EMBEDDED).build());
        assertQuery(TestHelper.defaultConfig().with(PDB_NAME, "").build());
    }

    @Test
    @FixFor("DBZ-5648")
    public void testLogMinerQueryWithLobEnabled() {
        assertQuery(TestHelper.defaultConfig().with(LOB_ENABLED, true).build());
        assertQuery(TestHelper.defaultConfig().with(PDB_NAME, "").with(LOB_ENABLED, true).build());
    }

    @Test
    @FixFor("debezium/dbz#2666")
    public void testLogMinerQueryWithInternalEventsIncluded() {
        assertQuery(TestHelper.defaultConfig().with(LOG_MINING_INCLUDE_INTERNAL_EVENTS, true).build());
        assertQuery(TestHelper.defaultConfig().with(PDB_NAME, "").with(LOG_MINING_INCLUDE_INTERNAL_EVENTS, true).build());
    }

    @Test
    @FixFor("debezium/dbz#1960")
    public void testLogMinerQueryWithLobEnabledAndInternalEventsIncluded() {
        assertQuery(TestHelper.defaultConfig().with(LOB_ENABLED, true).with(LOG_MINING_INCLUDE_INTERNAL_EVENTS, true).build());
        assertQuery(TestHelper.defaultConfig().with(PDB_NAME, "").with(LOB_ENABLED, true).with(LOG_MINING_INCLUDE_INTERNAL_EVENTS, true).build());
    }

    @Test
    @FixFor("DBZ-7847")
    public void testTableIncludeListWithMoreThan1000Elements() {
        String tables = IntStream.range(0, 1001).mapToObj(i -> "DEBEZIUM\\.T" + i).collect(Collectors.joining(","));
        assertQuery(getBuilderForMode(LogMiningQueryFilterMode.IN).with(TABLE_INCLUDE_LIST, tables));
        assertQuery(getBuilderForMode(LogMiningQueryFilterMode.IN).with(TABLE_EXCLUDE_LIST, tables));

        tables = IntStream.range(0, 2000).mapToObj(i -> "DEBEZIUM\\.T" + i).collect(Collectors.joining(","));
        assertQuery(getBuilderForMode(LogMiningQueryFilterMode.IN).with(TABLE_INCLUDE_LIST, tables));
        assertQuery(getBuilderForMode(LogMiningQueryFilterMode.IN).with(TABLE_EXCLUDE_LIST, tables));
    }

    @Test
    @FixFor("DBZ-8904")
    public void testClientIdIncludeExclude() {
        assertQuery(TestHelper.defaultConfig().with(OracleConnectorConfig.LOG_MINING_CLIENTID_EXCLUDE_LIST, "abc,xyz").build());
        assertQuery(TestHelper.defaultConfig().with(OracleConnectorConfig.LOG_MINING_CLIENTID_INCLUDE_LIST, "abc,xyz").build());
    }

    @Test
    @FixFor("debezium/dbz#1663")
    public void testDeferredTransactionStartBufferingBehavior() {
        assertQuery(TestHelper.defaultConfig().with(OracleConnectorConfig.LOG_MINING_BUFFER_DEFERRED_TRANSACTION_START, false).build());
    }

    @Test
    @FixFor("debezium/dbz#1663")
    public void testLogMinerQueryWithUsernameNotTracked() {
        assertQuery(new ConfigBuilder().with(OracleConnectorConfig.LOG_MINING_BUFFER_TRACK_USERNAME, "false"));
    }

    @Test
    @FixFor("debezium/dbz#1663")
    public void testLogMinerQueryWithRsIdNotTracked() {
        assertQuery(new ConfigBuilder().with(OracleConnectorConfig.LOG_MINING_BUFFER_TRACK_RS_ID, "false"));
    }

    @Test
    @FixFor("debezium/dbz#1663")
    public void testLogMinerQueryWithClientIdNotTracked() {
        assertQuery(new ConfigBuilder().with(OracleConnectorConfig.LOG_MINING_BUFFER_TRACK_CLIENT_ID, "false"));
    }

    @Test
    @FixFor("debezium/dbz#1663")
    public void testLogMinerQueryWithStartTimestampNotTracked() {
        assertQuery(new ConfigBuilder().with(OracleConnectorConfig.LOG_MINING_BUFFER_TRACK_START_TIMESTAMP, "false"));
    }

    @Test
    @FixFor("debezium/dbz#1663")
    public void testLogMinerQueryWithCommitTimestampNotTracked() {
        assertQuery(new ConfigBuilder().with(OracleConnectorConfig.LOG_MINING_BUFFER_TRACK_COMMIT_TIMESTAMP, "false"));
    }

    @Test
    @FixFor("debezium/dbz#1663")
    public void testLogMinerQueryWithAllOptionalColumnsNotTracked() {
        assertQuery(new ConfigBuilder()
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_TRACK_USERNAME, "false")
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_TRACK_RS_ID, "false")
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_TRACK_CLIENT_ID, "false")
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_TRACK_START_TIMESTAMP, "false")
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_TRACK_COMMIT_TIMESTAMP, "false"));
    }

    @Test
    @FixFor("dbz#2598")
    public void testUnresolvedObjectsAreMinedWhenTheDictionaryCanDriftFromTheRedo() {
        final String tables = "DEBEZIUM\\.T1,DEBEZIUM\\.T2";
        final String unresolvedObjectClause = "TABLE_NAME LIKE 'OBJ#%'";

        for (LogMiningQueryFilterMode mode : List.of(LogMiningQueryFilterMode.IN, LogMiningQueryFilterMode.REGEX)) {
            // A dictionary built from a file is a point-in-time copy, so objects created or changed after
            // the build are reported as OBJ#<id> and must still be returned to be resolved by object id.
            final OracleConnectorConfig dictionaryFromFile = getBuilderForStrategy(mode, LogMiningStrategy.DICTIONARY_FROM_FILE)
                    .with(TABLE_INCLUDE_LIST, tables)
                    .build();
            assertThat(new BufferedLogMinerQueryBuilder(dictionaryFromFile).getQuery()).contains(unresolvedObjectClause);
            assertQuery(dictionaryFromFile);

            // The online catalog always describes the redo being mined, so the rows are of no use.
            final OracleConnectorConfig onlineCatalog = getBuilderForStrategy(mode, LogMiningStrategy.ONLINE_CATALOG)
                    .with(TABLE_INCLUDE_LIST, tables)
                    .build();
            assertThat(new BufferedLogMinerQueryBuilder(onlineCatalog).getQuery()).doesNotContain(unresolvedObjectClause);
            assertQuery(onlineCatalog);
        }
    }

    @Test
    public void testDroppedTableRecoveryMinesObjectIdAndRecycleBinNames() {
        final String tables = "DEBEZIUM\\.T1,DEBEZIUM\\.T2";
        final String objClause = "TABLE_NAME LIKE 'OBJ#%'";
        final String binClause = "TABLE_NAME LIKE 'BIN$%'";

        for (LogMiningQueryFilterMode mode : List.of(LogMiningQueryFilterMode.IN, LogMiningQueryFilterMode.REGEX)) {
            for (LogMiningStrategy strategy : List.of(LogMiningStrategy.ONLINE_CATALOG, LogMiningStrategy.CATALOG_IN_REDO,
                    LogMiningStrategy.DICTIONARY_FROM_FILE, LogMiningStrategy.HYBRID)) {
                // The option is off by default: the query is unchanged, the recycle bin is never mined.
                final OracleConnectorConfig off = getBuilderForStrategy(mode, strategy)
                        .with(STORE_ONLY_CAPTURED_TABLES_DDL, "true")
                        .with(TABLE_INCLUDE_LIST, tables)
                        .build();
                assertThat(off.isLogMiningDroppedTableRecovery()).isFalse();
                final String offQuery = new BufferedLogMinerQueryBuilder(off).getQuery();
                assertThat(offQuery).doesNotContain(binClause);
                if (strategy.isDictionaryMismatchPossible()) {
                    assertThat(offQuery).contains(objClause);
                }
                else {
                    assertThat(offQuery).doesNotContain(objClause);
                }
                assertQuery(off);

                // Enabled: rows of dropped tables reach the connector. A strategy with which a dictionary mismatch is possible
                // is not changed.
                final OracleConnectorConfig on = getBuilderForStrategy(mode, strategy)
                        .with(OracleConnectorConfig.LOG_MINING_DROPPED_TABLE_RECOVERY, "true")
                        .with(STORE_ONLY_CAPTURED_TABLES_DDL, "true")
                        .with(TABLE_INCLUDE_LIST, tables)
                        .build();
                assertThat(on.isLogMiningDroppedTableRecovery()).isTrue();
                final String onQuery = new BufferedLogMinerQueryBuilder(on).getQuery();
                assertQuery(on);
                if (strategy.isDictionaryMismatchPossible()) {
                    assertThat(onQuery).isEqualTo(offQuery);
                    assertThat(new UnbufferedLogMinerQueryBuilder(on).getQuery())
                            .isEqualTo(new UnbufferedLogMinerQueryBuilder(off).getQuery());
                    continue;
                }
                assertThat(onQuery).contains("(TABLE_NAME IS NULL OR " + objClause + " OR " + binClause + " OR ");

                // Nothing else changes, apart from the DDL that the unbuffered adapter reads
                final String added = objClause + " OR " + binClause + " OR ";
                assertThat(onQuery.replace(added, "")).isEqualTo(offQuery);
                final String offDdl = "(COMMIT_SCN IS NULL AND INFO IN (' DDL', 'USER DDL (PlSql=0 RecDep=0)'))";
                final String onDdl = "(COMMIT_SCN IS NULL AND (INFO = ' DDL' OR INFO LIKE 'USER DDL%'))";
                final String unbufferedOff = new UnbufferedLogMinerQueryBuilder(off).getQuery();
                final String unbufferedOn = new UnbufferedLogMinerQueryBuilder(on).getQuery();
                assertThat(unbufferedOff).contains(offDdl);
                assertThat(unbufferedOn).contains(onDdl);
                assertThat(unbufferedOn.replace(added, "").replace(onDdl, offDdl)).isEqualTo(unbufferedOff);
            }
        }
    }

    @Test
    @FixFor("debezium/dbz#3365")
    public void testDroppedTableRecoveryReadsDdlOfTablesNotCapturedWhenUnbuffered() {
        final String ddl = " OR (OPERATION_CODE = 5 AND INFO NOT LIKE 'INTERNAL DDL%'))";

        for (LogMiningQueryFilterMode mode : LogMiningQueryFilterMode.values()) {
            for (LogMiningStrategy strategy : List.of(LogMiningStrategy.ONLINE_CATALOG, LogMiningStrategy.HYBRID)) {
                for (String recovery : List.of("true", "false")) {
                    final ConfigBuilder builder = getBuilderForStrategy(mode, strategy)
                            .with(OracleConnectorConfig.LOG_MINING_DROPPED_TABLE_RECOVERY, recovery)
                            .with(SCHEMA_INCLUDE_LIST, "DEBEZIUM")
                            .with(TABLE_INCLUDE_LIST, "DEBEZIUM\\.T1");
                    final String capturedTables = new UnbufferedLogMinerQueryBuilder(
                            builder.with(STORE_ONLY_CAPTURED_TABLES_DDL, "true").build()).getQuery();
                    final String allTables = new UnbufferedLogMinerQueryBuilder(
                            builder.with(STORE_ONLY_CAPTURED_TABLES_DDL, "false").build()).getQuery();

                    assertThat(capturedTables).doesNotContain(ddl);
                    if (strategy == LogMiningStrategy.ONLINE_CATALOG && recovery.equals("true")) {
                        // LogMiner reports the DDL that renames a table to a captured name with the old name, so the
                        // name filters, and only these, do not apply to DDL
                        final int names = capturedTables.indexOf("(TABLE_NAME IS NULL OR ");
                        assertThat(names).isPositive();
                        assertThat(allTables).isEqualTo(
                                capturedTables.substring(0, names) + "((" + capturedTables.substring(names) + ")" + ddl);
                    }
                    else {
                        assertThat(allTables).isEqualTo(capturedTables);
                    }
                }
            }
        }
    }

    @Test
    @FixFor("debezium/dbz#2991")
    public void testInModeSchemaAndTableInClausesAreCorrelatedSubqueries() {
        final OracleConnectorConfig config = getBuilderForMode(LogMiningQueryFilterMode.IN)
                .with(SCHEMA_INCLUDE_LIST, "debezium")
                .with(TABLE_INCLUDE_LIST, "debezium\\.t1,DEBEZIUM\\.T2")
                .build();

        assertThat(new BufferedLogMinerQueryBuilder(config).getQuery())
                .contains("(SEG_OWNER IS NULL OR EXISTS (SELECT 1 FROM DUAL WHERE UPPER(SEG_OWNER) IN ('UNKNOWN','DEBEZIUM')))")
                .contains("(TABLE_NAME IS NULL OR EXISTS (SELECT 1 FROM DUAL WHERE UPPER(SEG_OWNER || '.' || TABLE_NAME) IN ('DEBEZIUM.T1','DEBEZIUM.T2')))");
        assertQuery(config);
    }

    @Test
    @FixFor("debezium/dbz#2991")
    public void testInModeExcludeListsAreCorrelatedSubqueries() {
        final OracleConnectorConfig config = getBuilderForMode(LogMiningQueryFilterMode.IN)
                .with(SCHEMA_EXCLUDE_LIST, "other")
                .with(TABLE_EXCLUDE_LIST, "other\\.t1")
                .build();

        assertThat(new BufferedLogMinerQueryBuilder(config).getQuery())
                .contains("EXISTS (SELECT 1 FROM DUAL WHERE UPPER(SEG_OWNER) NOT IN (")
                .contains(
                        "(TABLE_NAME IS NULL OR TABLE_NAME NOT LIKE 'MLOG$%' OR EXISTS (SELECT 1 FROM DUAL WHERE UPPER(SEG_OWNER || '.' || TABLE_NAME) NOT IN ('OTHER.T1')))");
        assertQuery(config);
    }

    @Test
    @FixFor("debezium/dbz#2991")
    public void testInModeSignalTableStaysOutsideCorrelatedSubquery() {
        final OracleConnectorConfig config = getBuilderForMode(LogMiningQueryFilterMode.IN)
                .with(TABLE_INCLUDE_LIST, "DEBEZIUM\\.T1")
                .with(SIGNAL_DATA_COLLECTION, TestHelper.getDatabaseName() + ".DEBEZIUM1.SIGNAL_TABLE")
                .build();

        assertThat(new BufferedLogMinerQueryBuilder(config).getQuery())
                .contains(
                        "UPPER(SEG_OWNER || '.' || TABLE_NAME) = 'DEBEZIUM1.SIGNAL_TABLE' OR EXISTS (SELECT 1 FROM DUAL WHERE UPPER(SEG_OWNER || '.' || TABLE_NAME) IN ('DEBEZIUM.T1'))");
        assertQuery(config);
    }

    @Test
    @FixFor("debezium/dbz#2991")
    public void testRegexModeDoesNotUseCorrelatedSubqueries() {
        final OracleConnectorConfig config = getBuilderForMode(LogMiningQueryFilterMode.REGEX)
                .with(SCHEMA_INCLUDE_LIST, "DEBEZIUM")
                .with(TABLE_INCLUDE_LIST, "DEBEZIUM\\.T1")
                .build();

        assertThat(new BufferedLogMinerQueryBuilder(config).getQuery()).doesNotContain("EXISTS (");
        assertQuery(config);
    }

    private ConfigBuilder getBuilderForStrategy(LogMiningQueryFilterMode mode, LogMiningStrategy strategy) {
        return getBuilderForMode(mode)
                .with(OracleConnectorConfig.LOG_MINING_STRATEGY, strategy.getValue())
                .with(OracleConnectorConfig.LOG_MINING_PATH_DICTIONARY, "/tmp/dictionary.dat");
    }

    private void testLogMinerQueryFilterMode(LogMiningQueryFilterMode mode) {
        // Default configuration
        assertQuery(getBuilderForMode(mode));

        // Schema Includes/Excludes
        final String schemas = "DEBEZIUM1,DEBEZIUM2, DEBEZIUM3, DEBEZIUM4";
        assertQuery(getBuilderForMode(mode).with(SCHEMA_INCLUDE_LIST, schemas));
        assertQuery(getBuilderForMode(mode).with(SCHEMA_EXCLUDE_LIST, schemas));

        // Table Include/Excludes
        final String tables = "DEBEZIUM\\.T1,DEBEZIUM\\.T2, DEBEZIUM\\.T3, DEBEZIUM\\.T4";
        assertQuery(getBuilderForMode(mode).with(TABLE_INCLUDE_LIST, tables));
        assertQuery(getBuilderForMode(mode).with(SCHEMA_EXCLUDE_LIST, tables));

        // Username Include/Excludes
        final String users = "U1,U2, U3, U4";
        assertQuery(getBuilderForMode(mode).with(LOG_MINING_USERNAME_INCLUDE_LIST, users));
        assertQuery(getBuilderForMode(mode).with(LOG_MINING_USERNAME_EXCLUDE_LIST, users));

        // Client Id Include/Excludes
        final String clientIds = "abc,xyz";
        assertQuery(getBuilderForMode(mode).with(OracleConnectorConfig.LOG_MINING_CLIENTID_INCLUDE_LIST, clientIds));
        assertQuery(getBuilderForMode(mode).with(OracleConnectorConfig.LOG_MINING_CLIENTID_EXCLUDE_LIST, clientIds));

        // Table Includes/Exclude without Signal Collection Table + Signal Data Collection Specified
        final String signalTable = TestHelper.getDatabaseName() + ".DEBEZIUM1.SIGNAL_TABLE";
        assertQuery(getBuilderForMode(mode).with(TABLE_INCLUDE_LIST, tables).with(SIGNAL_DATA_COLLECTION, signalTable));
        assertQuery(getBuilderForMode(mode).with(TABLE_EXCLUDE_LIST, tables).with(SIGNAL_DATA_COLLECTION, signalTable));

        // Table Include with Signal Collection Table + Signal Data Collection Specified
        final String tables2 = tables + ",DEBEZIUM1\\.SIGNAL_TABLE";
        assertQuery(getBuilderForMode(mode).with(TABLE_INCLUDE_LIST, tables2).with(SIGNAL_DATA_COLLECTION, signalTable));

        // Complex Multi-Include/Multi-Exclude scenario
        assertQuery(getBuilderForMode(mode).with(SCHEMA_INCLUDE_LIST, schemas).with(TABLE_INCLUDE_LIST, tables).with(LOG_MINING_USERNAME_INCLUDE_LIST, users));
        assertQuery(getBuilderForMode(mode).with(SCHEMA_EXCLUDE_LIST, schemas).with(TABLE_EXCLUDE_LIST, tables).with(LOG_MINING_USERNAME_EXCLUDE_LIST, users));

        // Complex Mash-up Include/Excludes
        assertQuery(getBuilderForMode(mode).with(SCHEMA_INCLUDE_LIST, schemas).with(TABLE_EXCLUDE_LIST, tables).with(LOG_MINING_USERNAME_INCLUDE_LIST, users));
    }

    private ConfigBuilder getBuilderForMode(LogMiningQueryFilterMode mode) {
        return new ConfigBuilder().with(LOG_MINING_QUERY_FILTER_MODE, mode.getValue());
    }

    private void assertQuery(Configuration configuration) {
        assertQuery(new OracleConnectorConfig(configuration));
    }

    private void assertQuery(OracleConnectorConfig config) {
        assertThat(new BufferedLogMinerQueryBuilder(config).getQuery()).isEqualTo(getBufferedQuery(config));
    }

    private void assertQuery(ConfigBuilder builder) {
        // STORE_ONLY_CAPTURED_TABLES_DDL default (false)
        OracleConnectorConfig config = builder.with(STORE_ONLY_CAPTURED_TABLES_DDL, "false").build();
        assertThat(new BufferedLogMinerQueryBuilder(config).getQuery()).isEqualTo(getBufferedQuery(config));

        // STORE_ONLY_CAPTURED_TABLES_DDL non-default (true)
        config = builder.with(STORE_ONLY_CAPTURED_TABLES_DDL, "true").build();
        assertThat(new BufferedLogMinerQueryBuilder(config).getQuery()).isEqualTo(getBufferedQuery(config));
    }

    private String buildSelectColumns(OracleConnectorConfig config) {
        final List<String> columns = new ArrayList<>();
        // Mandatory first
        columns.add("SCN");
        columns.add(config.isLogMiningIncludeInternalEvents()
                ? "CASE WHEN OPERATION_CODE IN (0, 118) THEN NULL ELSE SQL_REDO END SQL_REDO"
                : "SQL_REDO");
        columns.add("OPERATION_CODE");
        columns.add("TIMESTAMP");
        columns.add("XID");
        columns.add("CSF");
        columns.add("TABLE_NAME");
        columns.add("SEG_OWNER");
        columns.add("OPERATION");
        columns.add("ROW_ID");
        columns.add("ROLLBACK");
        columns.add("STATUS");
        columns.add("INFO");
        columns.add("SSN");
        columns.add("THREAD#");
        columns.add("DATA_OBJ#");
        columns.add("DATA_OBJV#");
        columns.add("DATA_OBJD#");
        columns.add("START_SCN");
        columns.add("COMMIT_SCN");
        columns.add("SEQUENCE#");

        // Optional added at the end, order must match AbstractLogMinerQueryBuilder.buildColumnList()
        if (config.isLogMiningBufferTrackStartTimestamp()) {
            columns.add("START_TIMESTAMP");
        }
        if (config.isLogMiningBufferTrackCommitTimestamp()) {
            columns.add("COMMIT_TIMESTAMP");
        }
        if (config.isLogMiningBufferTrackRsId()) {
            columns.add("RS_ID");
        }
        if (config.isLogMiningBufferTrackUsername()) {
            columns.add("USERNAME");
        }
        if (config.isLogMiningBufferTrackClientId()) {
            columns.add("CLIENT_ID");
        }

        return String.join(", ", columns) + " ";
    }

    private String getBufferedQuery(OracleConnectorConfig config) {
        final String internalEventsPredicate = " OR OPERATION_CODE IN (0, 118)";
        final String operationDdlPredicate = " OR (OPERATION_CODE = 5 AND INFO NOT LIKE 'INTERNAL DDL%')";

        String query = "SELECT " + buildSelectColumns(config) + "FROM V$LOGMNR_CONTENTS WHERE ";

        query += "SCN > ? AND SCN <= ?";
        query += getPdbPredicate(config);
        query += " AND ";

        if (!config.storeOnlyCapturedTables()) {
            query += "((";
        }

        final String codes = config.isLobEnabled()
                ? "1,2,3,6,7,9,10,11,27,29,34,36,68,70,71,91,92,93,255"
                : "1,2,3,6,7,27,34,36,255";

        query += "(";
        query += "OPERATION_CODE IN (" + codes + ")";
        query += config.isLogMiningIncludeInternalEvents() ? internalEventsPredicate : "";
        query += config.storeOnlyCapturedTables() ? operationDdlPredicate : "";
        query += ")";

        query += getUserNamePredicate(config);
        query += getClientIdPredicate(config);
        query += getSchemaNamesPredicate(config);
        query += getTableNamesPredicate(config);

        if (!config.storeOnlyCapturedTables()) {
            query += ")" + operationDdlPredicate + ")";
        }

        return query;
    }

    private String getPdbPredicate(OracleConnectorConfig config) {
        if (!Strings.isNullOrEmpty(config.getPdbName())) {
            return " AND SRC_CON_NAME = '" + config.getPdbName() + "'";
        }
        return "";
    }

    private String getUserNamePredicate(OracleConnectorConfig config) {
        final LogMiningQueryFilterMode queryFilterMode = config.getLogMiningQueryFilterMode();
        final Set<String> includes = config.getLogMiningUsernameIncludes();
        final Set<String> excludes = config.getLogMiningUsernameExcludes();

        if (!includes.isEmpty() && !queryFilterMode.equals(LogMiningQueryFilterMode.NONE)) {
            return " AND "
                    + applyTransactionMarkerExclusions("UPPER(USERNAME) IN ('UNKNOWN'," + includes.stream().map(this::quote).collect(Collectors.joining(",")) + ")");
        }
        else if (!excludes.isEmpty() && !queryFilterMode.equals(LogMiningQueryFilterMode.NONE)) {
            return " AND " + applyTransactionMarkerExclusions(
                    "(UPPER(USERNAME) NOT IN (" + excludes.stream().map(this::quote).collect(Collectors.joining(",")) + ") OR USERNAME IS NULL)");
        }
        else {
            return "";
        }
    }

    private String getClientIdPredicate(OracleConnectorConfig config) {
        final LogMiningQueryFilterMode queryFilterMode = config.getLogMiningQueryFilterMode();
        final Set<String> includes = config.getLogMiningClientIdIncludes();
        final Set<String> excludes = config.getLogMiningClientIdExcludes();

        if (!includes.isEmpty() && !queryFilterMode.equals(LogMiningQueryFilterMode.NONE)) {
            return " AND " + applyTransactionMarkerExclusions("UPPER(CLIENT_ID) IN (" + includes.stream().map(this::quoteUpper).collect(Collectors.joining(",")) + ")");
        }
        else if (!excludes.isEmpty() && !queryFilterMode.equals(LogMiningQueryFilterMode.NONE)) {
            return " AND " + applyTransactionMarkerExclusions(
                    "(UPPER(CLIENT_ID) NOT IN (" + excludes.stream().map(this::quoteUpper).collect(Collectors.joining(",")) + ") OR CLIENT_ID IS NULL)");
        }
        else {
            return "";
        }
    }

    private String applyTransactionMarkerExclusions(String fragment) {
        if (!Strings.isNullOrBlank(fragment)) {
            return "(CASE WHEN OPERATION_CODE IN (6,7,36) THEN 1 ELSE CASE WHEN " + fragment + " THEN 1 ELSE 0 END END = 1)";
        }
        return fragment;
    }

    private Set<String> getExcludedSchemas() {
        return OracleConnectorConfig.EXCLUDED_SCHEMAS.stream().map(String::toUpperCase).collect(Collectors.toCollection(LinkedHashSet::new));
    }

    private String getSchemaNamesPredicate(OracleConnectorConfig config) {
        final String fieldName = "SEG_OWNER";
        final String includeList = config.schemaIncludeList();
        final String excludeList = config.schemaExcludeList();
        if (LogMiningQueryFilterMode.NONE.equals(config.getLogMiningQueryFilterMode()) ||
                (Strings.isNullOrEmpty(includeList) && Strings.isNullOrEmpty(excludeList))) {
            // Only built-in excluded schemas within in-clause
            return " AND (" + fieldName + " IS NULL OR " + getIn(fieldName, getExcludedSchemas(), true, false) + ")";
        }
        else if (config.getLogMiningQueryFilterMode().equals(LogMiningQueryFilterMode.IN)) {
            // Use IN-clauses
            final String inClause;
            if (!Strings.isNullOrEmpty(includeList)) {
                inClause = getIn(fieldName, getSchemaIncludes(includeList, false), false, true);
            }
            else {
                // Exclusions are defined (either built-in or both built-in and provided
                inClause = getIn(fieldName, getSchemaExcludes(excludeList, false), true, true);
            }
            return " AND (" + fieldName + " IS NULL OR " + getExists(inClause) + ")";
        }
        else {
            // Regular Expressions
            final String otherClause;
            final String regExpLikeClause;
            if (!Strings.isNullOrEmpty(includeList)) {
                // Inclusions are defined
                regExpLikeClause = getRegexpLike(fieldName, getSchemaIncludes(includeList, true), false);
                otherClause = fieldName + " = 'UNKNOWN'";
            }
            else {
                // Exclusions are defined (either built-in or both built-in and provided
                regExpLikeClause = getRegexpLike(fieldName, getSchemaExcludes(excludeList, true), true);
                otherClause = fieldName + " NOT IN (" + getExcludedSchemas().stream().map(v -> "'" + v + "'").collect(Collectors.joining(",")) + ")";
            }
            return " AND (" + fieldName + " IS NULL OR " + otherClause + " OR " + regExpLikeClause + ")";
        }
    }

    private String getTableNamesPredicate(OracleConnectorConfig config) {
        final String fieldName = "SEG_OWNER || '.' || TABLE_NAME";
        final String includeList = config.tableIncludeList();
        final String excludeList = config.tableExcludeList();
        if (config.getLogMiningQueryFilterMode().equals(LogMiningQueryFilterMode.NONE) ||
                (Strings.isNullOrEmpty(includeList) && Strings.isNullOrEmpty(excludeList))) {
            return " AND (TABLE_NAME IS NULL OR TABLE_NAME NOT LIKE 'MLOG$%')";
        }
        else if (config.getLogMiningQueryFilterMode().equals(LogMiningQueryFilterMode.IN)) {
            // Use IN-clauses
            final String inClause;
            if (!Strings.isNullOrEmpty(includeList)) {
                inClause = getIn(fieldName, getTableIncludeOrExclude(includeList, false), false, true);
            }
            else {
                inClause = getIn(fieldName, getTableIncludeOrExclude(excludeList, false), true, true);
            }
            final String signalDataClause = getSignalDataCollectionTableClause(config);

            String result = " AND (TABLE_NAME IS NULL OR ";
            if (config.getLogMiningStrategy().isDictionaryMismatchPossible() || config.isLogMiningDroppedTableRecovery()) {
                result += "TABLE_NAME LIKE 'OBJ#%' OR ";
            }
            if (config.isLogMiningDroppedTableRecovery() && !config.getLogMiningStrategy().isDictionaryMismatchPossible()) {
                result += "TABLE_NAME LIKE 'BIN$%' OR ";
            }

            if (Strings.isNullOrEmpty(includeList)) {
                result += "TABLE_NAME NOT LIKE 'MLOG$%' OR ";
            }

            return result + signalDataClause + getExists(inClause) + ")";
        }
        else {
            // Regular Expressions
            final String regExpLikeClause;
            if (!Strings.isNullOrEmpty(includeList)) {
                regExpLikeClause = getRegexpLike(fieldName, getTableIncludeOrExclude(includeList, true), false);
            }
            else {
                regExpLikeClause = getRegexpLike(fieldName, getTableIncludeOrExclude(excludeList, true), true);
            }
            final String signalDataClause = getSignalDataCollectionTableClause(config);

            String result = " AND (TABLE_NAME IS NULL OR ";
            if (config.getLogMiningStrategy().isDictionaryMismatchPossible() || config.isLogMiningDroppedTableRecovery()) {
                result += "TABLE_NAME LIKE 'OBJ#%' OR ";
            }
            if (config.isLogMiningDroppedTableRecovery() && !config.getLogMiningStrategy().isDictionaryMismatchPossible()) {
                result += "TABLE_NAME LIKE 'BIN$%' OR ";
            }

            if (Strings.isNullOrEmpty(includeList)) {
                result += "TABLE_NAME NOT LIKE 'MLOG$%' OR ";
            }

            return result + signalDataClause + regExpLikeClause + ")";
        }
    }

    private String getSignalDataCollectionTableClause(OracleConnectorConfig config) {
        if (!config.getSignalingDataCollectionIds().isEmpty()) {
            final TableId tableId = TableId.parse(config.getSignalingDataCollectionIds().get(0));

            boolean foundMatch = false;
            final List<Pattern> includeList = Strings.listOfRegex(config.tableIncludeList(), Pattern.CASE_INSENSITIVE);
            for (Pattern pattern : includeList) {
                if (config.getLogMiningQueryFilterMode().equals(LogMiningQueryFilterMode.REGEX)) {
                    if (pattern.matcher(tableId.identifier()).matches()) {
                        foundMatch = true;
                        break;
                    }
                }
                else {
                    if (pattern.matcher(tableId.schema() + "." + tableId.table()).matches()) {
                        foundMatch = true;
                        break;
                    }
                }
            }

            if (!foundMatch) {
                // User did not include the signal table in the include list
                // We need to explicitly add it.
                return new StringBuilder()
                        .append("UPPER(SEG_OWNER || '.' || TABLE_NAME) = '")
                        .append(tableId.schema().toUpperCase())
                        .append('.')
                        .append(tableId.table().toUpperCase())
                        .append("' OR ")
                        .toString();
            }
        }
        return "";
    }

    private String getExists(String predicate) {
        return "EXISTS (SELECT 1 FROM DUAL WHERE " + predicate + ")";
    }

    private String getIn(String columnName, Collection<String> values, boolean negated, boolean caseInsensitive) {
        final StringBuilder predicate = new StringBuilder();

        final List<?> listValues = Arrays.asList(values.toArray());
        final int buckets = (listValues.size() + IN_CLAUSE_MAX_ELEMENTS - 1) / IN_CLAUSE_MAX_ELEMENTS;
        for (int bucket = 0; bucket < buckets; bucket++) {
            if (bucket > 0) {
                predicate.append(negated ? " AND " : " OR ");
            }
            if (caseInsensitive) {
                predicate.append("UPPER(").append(columnName).append(")");
            }
            else {
                predicate.append(columnName);
            }
            if (negated) {
                predicate.append(" NOT");
            }
            predicate.append(" IN (");

            final int startIndex = (bucket * IN_CLAUSE_MAX_ELEMENTS);
            final int endIndex = startIndex + Math.min(IN_CLAUSE_MAX_ELEMENTS, listValues.size() - startIndex);
            final List<?> subList = listValues.subList(startIndex, endIndex);

            for (Iterator<?> iterator = subList.iterator(); iterator.hasNext();) {
                final Object value = iterator.next();
                predicate.append("'").append(caseInsensitive ? value.toString().toUpperCase() : value).append("'");
                if (iterator.hasNext()) {
                    predicate.append(",");
                }
            }

            predicate.append(")");
        }

        return listValues.size() > IN_CLAUSE_MAX_ELEMENTS ? "(" + predicate + ")" : predicate.toString();
    }

    private String getRegexpLike(String columnName, Collection<Pattern> values, boolean negated) {
        final StringBuilder predicate = new StringBuilder();
        predicate.append("(");
        for (Iterator<Pattern> iterator = values.iterator(); iterator.hasNext();) {
            if (negated) {
                predicate.append("NOT ");
            }
            final Pattern pattern = iterator.next();
            predicate.append("REGEXP_LIKE(");
            predicate.append(columnName).append(",");
            predicate.append("'^").append(pattern.pattern()).append("$','i')");
            if (iterator.hasNext()) {
                predicate.append(negated ? " AND " : " OR ");
            }
        }
        predicate.append(")");
        return predicate.toString();
    }

    @SuppressWarnings("unchecked")
    private <T> List<T> getSchemaIncludes(String schemaIncludeList, boolean regex) {
        // When applying schema inclusions, we also want to specify the UNKNOWN variants
        final List<Object> inclusions = new ArrayList<>();
        if (!regex) {
            inclusions.add("UNKNOWN");
            inclusions.addAll(Strings.setOfTrimmed(schemaIncludeList, String::trim));
        }
        else {
            inclusions.addAll(Strings.listOfRegex(schemaIncludeList, Pattern.CASE_INSENSITIVE));
        }
        return (List<T>) inclusions;
    }

    @SuppressWarnings("unchecked")
    private <T> List<T> getSchemaExcludes(String schemaExcludeList, boolean regex) {
        // This is always a combination of the built-in excludes plus user defined excludes
        final List<Object> exclusions = new ArrayList<>();
        if (!regex) {
            exclusions.addAll(getExcludedSchemas());
            if (!Strings.isNullOrEmpty(schemaExcludeList)) {
                exclusions.addAll(Strings.setOfTrimmed(schemaExcludeList, String::new));
            }
        }
        else if (!Strings.isNullOrEmpty(schemaExcludeList)) {
            exclusions.addAll(Strings.listOfRegex(schemaExcludeList, Pattern.CASE_INSENSITIVE));
        }
        return (List<T>) exclusions;
    }

    @SuppressWarnings("unchecked")
    private <T> List<T> getTableIncludeOrExclude(String list, boolean regex) {
        final List<Object> values = new ArrayList<>();
        if (!regex) {
            // Explicitly replace all escaped characters due to Regex.
            values.addAll(Strings.listOfTrimmed(list, s -> s.split("[,]"), v -> v.replaceAll("\\\\", "")));
        }
        else {
            values.addAll(Strings.listOfRegex(list, Pattern.CASE_INSENSITIVE));
        }
        return (List<T>) values;
    }

    private String quote(String value) {
        return "'" + value + "'";
    }

    private String quoteUpper(String value) {
        return "'" + value.trim().toUpperCase() + "'";
    }

    private class ConfigBuilder {
        private final Configuration.Builder builder = TestHelper.defaultConfig();

        public ConfigBuilder with(Field field, String value) {
            builder.with(field, value);
            return this;
        }

        public OracleConnectorConfig build() {
            return new OracleConnectorConfig(builder.build());
        }
    }

}
