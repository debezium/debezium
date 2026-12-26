/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import io.debezium.config.Configuration;
import io.debezium.connector.oracle.junit.SkipOnDatabaseOption;
import io.debezium.connector.oracle.junit.SkipWhenAdapterNameIsNot;
import io.debezium.connector.oracle.junit.SkipWhenLogMiningStrategyIs;
import io.debezium.connector.oracle.logminer.AbstractLogMinerStreamingChangeEventSource;
import io.debezium.connector.oracle.util.TestHelper;
import io.debezium.doc.FixFor;
import io.debezium.embedded.async.AbstractAsyncEngineConnectorTest;
import io.debezium.junit.logging.LogInterceptor;

/**
 * Tests a table that is not captured and that was dropped before the connector mined its redo entries, with
 * {@code log.mining.dropped.table.recovery} enabled.
 * <p>
 * After the {@code DROP TABLE} LogMiner reports the changes of the table with a dictionary mismatch and, instead of
 * the table name, as {@code BIN$...} (the table is in the recycle bin) or as {@code UNKNOWN.OBJ# <id>} (the table
 * was dropped with {@code PURGE}). The recycle bin keeps the original name, so the filters decide. A purged table
 * cannot be attributed to a table, so the event processing failure handling mode decides.
 */
@SkipWhenAdapterNameIsNot(value = SkipWhenAdapterNameIsNot.AdapterName.ANY_LOGMINER, reason = "Applies to LogMiner only")
@SkipWhenLogMiningStrategyIs(value = SkipWhenLogMiningStrategyIs.Strategy.HYBRID, reason = "The hybrid strategy resolves dropped tables on its own")
public class OracleDroppedExcludedTableRecoveryIT extends AbstractAsyncEngineConnectorTest {

    /** How the table that is dropped is kept out of the capture */
    enum Filter {
        /** Only an exclude list, so every other name matches, also {@code BIN$...} and {@code OBJ# n}. */
        EXCLUDE_LIST,
        /** An exclude list, with the query filter of LogMiner in regex mode. */
        EXCLUDE_LIST_REGEX_QUERY_FILTER,
        /** An include list with a negative lookahead, so every other name matches, also {@code BIN$...} and {@code OBJ# n}. */
        INCLUDE_LIST_WITH_LOOKAHEAD,
        /** An include list that names the captured table only. */
        EXPLICIT_INCLUDE_LIST
    }

    /** How the rows of the dropped table are stored, which decides what object id LogMiner reports for them */
    enum Shape {
        HEAP(""),
        RANGE(" PARTITION BY RANGE (id) (PARTITION p1 VALUES LESS THAN (100), PARTITION p2 VALUES LESS THAN (MAXVALUE))"),
        IOT_OVERFLOW(" ORGANIZATION INDEX INCLUDING id OVERFLOW");

        private final String clause;

        Shape(String clause) {
            this.clause = clause;
        }
    }

    private static OracleConnection connection;

    @BeforeAll
    static void beforeClass() throws SQLException {
        connection = TestHelper.testConnection();
    }

    @AfterAll
    static void closeConnection() throws SQLException {
        if (connection != null) {
            connection.close();
        }
    }

    @BeforeEach
    void before() throws SQLException {
        setConsumeTimeout(TestHelper.defaultMessageConsumerPollTimeout(), TimeUnit.SECONDS);
        initializeConnectorTestFramework();
        cleanup();
        connection.execute("CREATE TABLE dbz_keep (id numeric(9,0) primary key, data varchar2(50))");
        TestHelper.streamTable(connection, "dbz_keep");
    }

    @AfterEach
    void after() throws SQLException {
        stopConnector();
        cleanup();
    }

    private void cleanup() {
        for (String table : new String[]{ "dbz_keep", "dbz_tmp_drop1" }) {
            try {
                connection.execute("DROP TABLE " + table + " PURGE");
            }
            catch (SQLException ignored) {
            }
        }
        try {
            connection.execute("PURGE RECYCLEBIN");
        }
        catch (SQLException ignored) {
        }
    }

    @ParameterizedTest
    @EnumSource(Filter.class)
    @FixFor("debezium/dbz#3365")
    public void shouldSkipTableInRecycleBin(Filter filter) throws Exception {
        verify(filter, Shape.HEAP, false, false);
    }

    @ParameterizedTest
    @EnumSource(Filter.class)
    @FixFor("debezium/dbz#3365")
    public void shouldSkipTableInRecycleBinWithLob(Filter filter) throws Exception {
        verify(filter, Shape.HEAP, false, true);
    }

    @ParameterizedTest
    @EnumSource(Filter.class)
    @FixFor("debezium/dbz#3365")
    public void shouldSkipTableDroppedWithPurge(Filter filter) throws Exception {
        verify(filter, Shape.HEAP, true, false);
    }

    @ParameterizedTest
    @EnumSource(Filter.class)
    @FixFor("debezium/dbz#3365")
    public void shouldSkipTableDroppedWithPurgeWithLob(Filter filter) throws Exception {
        verify(filter, Shape.HEAP, true, true);
    }

    /** The filters do not depend on how the table is stored, so one filter is enough. */
    @Test
    @FixFor("debezium/dbz#3365")
    @SkipOnDatabaseOption(value = "Partitioning", enabled = false)
    public void shouldSkipPartitionedTableInRecycleBin() throws Exception {
        verify(Filter.EXCLUDE_LIST, Shape.RANGE, false, false);
    }

    @Test
    @FixFor("debezium/dbz#3365")
    public void shouldSkipIndexOrganizedTableInRecycleBin() throws Exception {
        verify(Filter.EXCLUDE_LIST, Shape.IOT_OVERFLOW, false, false);
    }

    @Test
    @FixFor("debezium/dbz#3365")
    @SkipOnDatabaseOption(value = "Partitioning", enabled = false)
    public void shouldSkipPartitionedTableDroppedWithPurge() throws Exception {
        verify(Filter.EXCLUDE_LIST, Shape.RANGE, true, false);
    }

    @Test
    @FixFor("debezium/dbz#3365")
    public void shouldSkipIndexOrganizedTableDroppedWithPurge() throws Exception {
        verify(Filter.EXCLUDE_LIST, Shape.IOT_OVERFLOW, true, false);
    }

    private boolean isRunning() {
        try {
            assertConnectorIsRunning();
            return true;
        }
        catch (AssertionError e) {
            return false;
        }
    }

    private void verify(Filter filter, Shape shape, boolean purge, boolean blob) throws Exception {
        // The schema include list keeps the tables of other schemas of the database out of the test
        Configuration.Builder builder = TestHelper.defaultConfig().with(OracleConnectorConfig.SCHEMA_INCLUDE_LIST, "DEBEZIUM");
        switch (filter) {
            case EXCLUDE_LIST -> builder = builder.with(OracleConnectorConfig.TABLE_EXCLUDE_LIST, "DEBEZIUM\\.DBZ_TMP_.*");
            case EXCLUDE_LIST_REGEX_QUERY_FILTER -> builder = builder
                    .with(OracleConnectorConfig.TABLE_EXCLUDE_LIST, "DEBEZIUM\\.DBZ_TMP_.*")
                    .with(OracleConnectorConfig.LOG_MINING_QUERY_FILTER_MODE, "regex");
            case INCLUDE_LIST_WITH_LOOKAHEAD -> builder = builder.with(OracleConnectorConfig.TABLE_INCLUDE_LIST, "DEBEZIUM\\.(?!DBZ_TMP_).*");
            case EXPLICIT_INCLUDE_LIST -> builder = builder.with(OracleConnectorConfig.TABLE_INCLUDE_LIST, "DEBEZIUM\\.DBZ_KEEP");
        }
        builder = builder.with(OracleConnectorConfig.LOG_MINING_DROPPED_TABLE_RECOVERY, true);
        if (blob) {
            builder = builder.with(OracleConnectorConfig.LOB_ENABLED, true);
        }
        final Configuration config = builder.build();
        final LogInterceptor logInterceptor = new LogInterceptor(AbstractLogMinerStreamingChangeEventSource.class);

        start(OracleConnector.class, config);
        assertConnectorIsRunning();
        waitForStreamingRunning(TestHelper.CONNECTOR_NAME, TestHelper.SERVER_NAME);

        connection.execute("INSERT INTO dbz_keep VALUES (1, 'before')");
        connection.execute("COMMIT");
        SourceRecords records = consumeRecordsByTopic(1);
        assertThat(records.recordsForTopic("server1.DEBEZIUM.DBZ_KEEP")).hasSize(1);

        stopConnector();

        // While the connector is down, the table that is not captured is changed, committed and dropped
        final String lob = blob ? ", content blob" : "";
        connection.execute("CREATE TABLE dbz_tmp_drop1 (id numeric(9,0) primary key, data varchar2(50)" + lob + ")" + shape.clause);
        TestHelper.streamTable(connection, "dbz_tmp_drop1");
        if (blob) {
            connection.execute("INSERT INTO dbz_tmp_drop1 (id, data, content) VALUES (1, 'x', EMPTY_BLOB())");
            connection.execute("DECLARE l BLOB; BEGIN SELECT content INTO l FROM dbz_tmp_drop1 WHERE id = 1 FOR UPDATE; "
                    + "DBMS_LOB.WRITEAPPEND(l, 8000, UTL_RAW.CAST_TO_RAW(RPAD('a', 8000, 'a'))); END;");
        }
        else {
            connection.execute("INSERT INTO dbz_tmp_drop1 (id, data) VALUES (1, 'x')");
        }
        connection.execute("UPDATE dbz_tmp_drop1 SET data = 'y' WHERE id = 1");
        connection.execute("INSERT INTO dbz_keep VALUES (2, 'after')");
        connection.execute("COMMIT");
        connection.execute("DROP TABLE dbz_tmp_drop1" + (purge ? " PURGE" : ""));
        connection.execute("INSERT INTO dbz_keep VALUES (3, 'after-drop')");
        connection.execute("COMMIT");

        start(OracleConnector.class, config);
        assertConnectorIsRunning();

        // Wait for the two changes of the captured table, which are the last ones in the redo log. Other records
        // (for example schema changes) are not counted, they are not what this test is about.
        final List<SourceRecord> all = new ArrayList<>();
        Awaitility.await()
                .atMost(Duration.ofSeconds(90))
                .pollInSameThread()
                .until(() -> {
                    consumeAvailableRecords(all::add);
                    return all.stream().filter(r -> r.topic().endsWith("DBZ_KEEP")).count() >= 2 || !isRunning();
                });
        // A connector that failed sends nothing more, only what it queued before is left to read
        consumeAvailableRecords(all::add);
        final List<SourceRecord> keep = all.stream().filter(r -> r.topic().endsWith("DBZ_KEEP")).toList();
        assertThat(keep).hasSize(2);
        assertThat(((Struct) keep.get(0).value()).getStruct("after").get("ID")).isEqualTo(2);
        assertThat(all.stream().filter(r -> r.topic().endsWith("DBZ_TMP_DROP1"))).isEmpty();
        assertConnectorIsRunning();
        assertThat(logInterceptor.containsWarnMessage("Cannot find the original table of")).isFalse();
        final int warnings = logInterceptor.getLogEntriesThatContainsMessage("Failed to resolve a table").size();
        if (purge && shape != Shape.HEAP) {
            // One for each object with changes, which are a partition, or the index and its overflow segment
            assertThat(warnings).isBetween(1, 2);
        }
        else {
            assertThat(warnings).isEqualTo(purge ? 1 : 0);
        }
    }
}
