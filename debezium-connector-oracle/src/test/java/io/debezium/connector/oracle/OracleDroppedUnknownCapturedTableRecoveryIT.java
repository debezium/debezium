/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import io.debezium.config.Configuration;
import io.debezium.connector.oracle.junit.SkipWhenAdapterNameIsNot;
import io.debezium.connector.oracle.junit.SkipWhenLogMiningStrategyIs;
import io.debezium.connector.oracle.logminer.AbstractLogMinerStreamingChangeEventSource;
import io.debezium.connector.oracle.util.TestHelper;
import io.debezium.doc.FixFor;
import io.debezium.embedded.async.AbstractAsyncEngineConnectorTest;
import io.debezium.junit.logging.LogInterceptor;

/**
 * Tests a table that the connector captures, which is created after the connector started and dropped before the
 * connector mined its changes, with {@code log.mining.dropped.table.recovery} enabled. LogMiner then reports the
 * changes as {@code BIN$...} or {@code UNKNOWN.OBJ# <id>} with a dictionary mismatch status, and the connector
 * resolves the table by the object id of its {@code CREATE TABLE}, so no change is lost and the connector keeps
 * running.
 */
@SkipWhenAdapterNameIsNot(value = SkipWhenAdapterNameIsNot.AdapterName.ANY_LOGMINER, reason = "Applies to LogMiner only")
@SkipWhenLogMiningStrategyIs(value = SkipWhenLogMiningStrategyIs.Strategy.HYBRID, reason = "The hybrid strategy resolves dropped tables on its own")
public class OracleDroppedUnknownCapturedTableRecoveryIT extends AbstractAsyncEngineConnectorTest {

    enum Filter {
        EXCLUDE_LIST,
        INCLUDE_LIST_WITH_LOOKAHEAD,
        SCHEMA_INCLUDE_LIST_AND_TABLE_EXCLUDE_LIST,
        INCLUDE_PATTERN_QUERY_FILTER_NONE,
        INCLUDE_PATTERN_QUERY_FILTER_REGEX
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
        for (String table : new String[]{ "dbz_keep", "dbz_new_1" }) {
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
    public void shouldHandleCapturedTableDroppedToRecycleBinBeforeItWasKnown(Filter filter) throws Exception {
        verify(filter, false, false);
    }

    @ParameterizedTest
    @EnumSource(Filter.class)
    @FixFor("debezium/dbz#3365")
    public void shouldHandleCapturedTableDroppedWithPurgeBeforeItWasKnown(Filter filter) throws Exception {
        verify(filter, true, false);
    }

    @ParameterizedTest
    @EnumSource(Filter.class)
    @FixFor("debezium/dbz#3365")
    public void shouldHandleCapturedTableDroppedToRecycleBinWhileConnectorWasDown(Filter filter) throws Exception {
        verify(filter, false, true);
    }

    @ParameterizedTest
    @EnumSource(Filter.class)
    @FixFor("debezium/dbz#3365")
    public void shouldHandleCapturedTableDroppedWithPurgeWhileConnectorWasDown(Filter filter) throws Exception {
        verify(filter, true, true);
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

    private void verify(Filter filter, boolean purge, boolean tableReadBeforeItWasDropped) throws Exception {
        Configuration.Builder builder = TestHelper.defaultConfig().with(OracleConnectorConfig.LOG_MINING_DROPPED_TABLE_RECOVERY, true);
        switch (filter) {
            case EXCLUDE_LIST -> builder = builder.with(OracleConnectorConfig.TABLE_EXCLUDE_LIST, "DEBEZIUM\\.DBZ_TMP_.*");
            case INCLUDE_LIST_WITH_LOOKAHEAD -> builder = builder.with(OracleConnectorConfig.TABLE_INCLUDE_LIST, "DEBEZIUM\\.(?!DBZ_TMP_).*");
            case SCHEMA_INCLUDE_LIST_AND_TABLE_EXCLUDE_LIST -> builder = builder
                    .with(OracleConnectorConfig.SCHEMA_INCLUDE_LIST, "DEBEZIUM")
                    .with(OracleConnectorConfig.TABLE_EXCLUDE_LIST, "DEBEZIUM\\.DBZ_TMP_.*");
            case INCLUDE_PATTERN_QUERY_FILTER_NONE -> builder = builder
                    .with(OracleConnectorConfig.TABLE_INCLUDE_LIST, "DEBEZIUM\\.(DBZ_KEEP|DBZ_NEW_.*)")
                    .with(OracleConnectorConfig.LOG_MINING_QUERY_FILTER_MODE, "none");
            case INCLUDE_PATTERN_QUERY_FILTER_REGEX -> builder = builder
                    .with(OracleConnectorConfig.TABLE_INCLUDE_LIST, "DEBEZIUM\\.(DBZ_KEEP|DBZ_NEW_.*)")
                    .with(OracleConnectorConfig.LOG_MINING_QUERY_FILTER_MODE, "regex");
        }
        final Configuration config = builder.build();
        final LogInterceptor logInterceptor = new LogInterceptor(AbstractLogMinerStreamingChangeEventSource.class);

        start(OracleConnector.class, config);
        assertConnectorIsRunning();
        waitForStreamingRunning(TestHelper.CONNECTOR_NAME, TestHelper.SERVER_NAME);

        connection.execute("INSERT INTO dbz_keep VALUES (1, 'before')");
        connection.execute("COMMIT");
        consumeRecordsByTopic(1);

        if (tableReadBeforeItWasDropped) {
            // The connector reads the change of the new table, then it is stopped, and the table is changed and dropped
            connection.execute("CREATE TABLE dbz_new_1 (id numeric(9,0) primary key, data varchar2(50))");
            TestHelper.streamTable(connection, "dbz_new_1");
            connection.execute("INSERT INTO dbz_new_1 VALUES (1, 'x')");
            connection.execute("COMMIT");
            final SourceRecords first = consumeRecordsByTopic(1);
            assertThat(first.recordsForTopic("server1.DEBEZIUM.DBZ_NEW_1")).hasSize(1);
            stopConnector();
        }
        else {
            stopConnector();
            connection.execute("CREATE TABLE dbz_new_1 (id numeric(9,0) primary key, data varchar2(50))");
            TestHelper.streamTable(connection, "dbz_new_1");
            connection.execute("INSERT INTO dbz_new_1 VALUES (1, 'x')");
        }
        connection.execute("UPDATE dbz_new_1 SET data = 'y' WHERE id = 1");
        connection.execute("COMMIT");
        connection.execute("DROP TABLE dbz_new_1" + (purge ? " PURGE" : ""));
        connection.execute("INSERT INTO dbz_keep VALUES (2, 'after-drop')");
        connection.execute("COMMIT");

        start(OracleConnector.class, config);

        // The row of dbz_keep is the last change in the redo log, so everything before it was processed when it arrives
        final List<SourceRecord> all = new ArrayList<>();
        final long deadline = System.currentTimeMillis() + 90_000;
        while (System.currentTimeMillis() < deadline) {
            consumeAvailableRecords(all::add);
            if (all.stream().anyMatch(r -> r.topic().endsWith("DBZ_KEEP")) || !isRunning()) {
                break;
            }
            Thread.sleep(500);
        }
        Thread.sleep(3_000);
        consumeAvailableRecords(all::add);

        final boolean running = isRunning();
        final List<String> newTable = all.stream().filter(r -> r.topic().endsWith("DBZ_NEW_1"))
                .map(OracleDroppedUnknownCapturedTableRecoveryIT::describe).toList();
        final boolean skipWarning = logInterceptor.getLoggingEvents("Skipping changes of table").stream()
                .anyMatch(e -> e.getFormattedMessage().contains("DBZ_NEW_1"));

        // The captured table is never skipped, the connector keeps running and no change is lost: the insert is
        // consumed before the connector stops when the table was read before it was dropped.
        assertThat(skipWarning).as("warning that the captured table is skipped").isFalse();
        assertThat(running).as("connector is running").isTrue();
        assertThat(newTable).as("events of the dropped table")
                .containsExactlyElementsOf(tableReadBeforeItWasDropped ? List.of("u:1:y") : List.of("c:1:x", "u:1:y"));
        assertThat(all.stream().filter(r -> r.topic().endsWith("DBZ_KEEP"))).hasSize(1);
    }

    private Configuration.Builder recoveryConfig() {
        return TestHelper.defaultConfig()
                .with(OracleConnectorConfig.TABLE_INCLUDE_LIST, "DEBEZIUM\\.(DBZ_KEEP|DBZ_NEW_.*)")
                .with(OracleConnectorConfig.LOG_MINING_QUERY_FILTER_MODE, "regex")
                .with(OracleConnectorConfig.LOG_MINING_DROPPED_TABLE_RECOVERY, true);
    }

    private List<SourceRecord> consumeUntilMarker(int marker) throws Exception {
        final List<SourceRecord> all = new ArrayList<>();
        final long deadline = System.currentTimeMillis() + 90_000;
        while (System.currentTimeMillis() < deadline) {
            consumeAvailableRecords(all::add);
            if (all.stream().anyMatch(r -> r.topic().endsWith("DBZ_KEEP") && ((Struct) r.value()).getStruct("after").get("ID").equals(marker)) || !isRunning()) {
                break;
            }
            Thread.sleep(500);
        }
        Thread.sleep(3_000);
        consumeAvailableRecords(all::add);
        return all;
    }

    /**
     * The connector is restarted after it processed the {@code CREATE TABLE} of a captured table and before any of
     * its changes: the object id of the table must come back from the schema history, otherwise the changes of the
     * table, dropped meanwhile, could not be resolved.
     */
    @Test
    @FixFor("debezium/dbz#3365")
    public void shouldResolveTableByObjectIdFromSchemaHistoryAfterRestartBetweenCreateAndChanges() throws Exception {
        final Configuration config = recoveryConfig().build();
        start(OracleConnector.class, config);
        assertConnectorIsRunning();
        waitForStreamingRunning(TestHelper.CONNECTOR_NAME, TestHelper.SERVER_NAME);

        connection.execute("CREATE TABLE dbz_new_1 (id numeric(9,0) primary key, data varchar2(50))");
        TestHelper.streamTable(connection, "dbz_new_1");
        connection.execute("INSERT INTO dbz_keep VALUES (1, 'after-create')");
        connection.execute("COMMIT");
        // The CREATE precedes the insert of the other table in the redo, so it was processed when the insert arrives
        final List<SourceRecord> before = consumeUntilMarker(1);
        assertThat(before.stream().filter(r -> r.topic().endsWith("DBZ_NEW_1"))).isEmpty();
        stopConnector();

        connection.execute("INSERT INTO dbz_new_1 VALUES (1, 'x')");
        connection.execute("UPDATE dbz_new_1 SET data = 'y' WHERE id = 1");
        connection.execute("COMMIT");
        connection.execute("DROP TABLE dbz_new_1 PURGE");
        connection.execute("INSERT INTO dbz_keep VALUES (2, 'after-drop')");
        connection.execute("COMMIT");

        start(OracleConnector.class, config);
        final List<SourceRecord> all = consumeUntilMarker(2);
        assertThat(isRunning()).as("connector is running").isTrue();
        assertThat(all.stream().filter(r -> r.topic().endsWith("DBZ_NEW_1")).map(OracleDroppedUnknownCapturedTableRecoveryIT::describe).toList())
                .containsExactly("c:1:x", "u:1:y");
    }

    /**
     * The user that creates the table is in {@code log.mining.schema.changes.username.exclude.list}, so the connector
     * does not read the {@code CREATE TABLE} and does not know the table. Its changes, read after it was dropped, cannot
     * be told apart from the changes of a captured table that is lost, so the connector must stop instead of skipping them.
     */
    @Test
    @FixFor("debezium/dbz#3365")
    public void shouldStopWhenCapturedTableWhoseCreateIsNotReadIsDroppedBeforeItsChangesAreMined() throws Exception {
        final Configuration config = recoveryConfig()
                .with(OracleConnectorConfig.LOG_MINING_SCHEMA_CHANGES_USERNAME_EXCLUDE_LIST, "SYS,SYSTEM," + TestHelper.SCHEMA_USER.toUpperCase())
                .build();
        start(OracleConnector.class, config);
        assertConnectorIsRunning();
        waitForStreamingRunning(TestHelper.CONNECTOR_NAME, TestHelper.SERVER_NAME);
        // The offset is stored with the first change that is streamed, without it the restart would take a new snapshot
        connection.execute("INSERT INTO dbz_keep VALUES (3, 'streamed')");
        connection.execute("COMMIT");
        consumeUntilMarker(3);
        stopConnector();

        connection.execute("CREATE TABLE dbz_new_1 (id numeric(9,0) primary key, data varchar2(50))");
        TestHelper.streamTable(connection, "dbz_new_1");
        connection.execute("INSERT INTO dbz_new_1 VALUES (1, 'x')");
        connection.execute("COMMIT");
        connection.execute("DROP TABLE dbz_new_1 PURGE");
        connection.execute("INSERT INTO dbz_keep VALUES (2, 'after-drop')");
        connection.execute("COMMIT");

        final LogInterceptor logInterceptor = new LogInterceptor(AbstractLogMinerStreamingChangeEventSource.class);
        start(OracleConnector.class, config);
        final long deadline = System.currentTimeMillis() + 90_000;
        while (System.currentTimeMillis() < deadline && isRunning()) {
            Thread.sleep(500);
        }
        assertThat(isRunning()).as("connector is running").isFalse();
        assertThat(logInterceptor.containsErrorMessage("Failed to resolve a table for object id")).isTrue();
    }

    private static String describe(SourceRecord record) {
        final Struct value = (Struct) record.value();
        final Struct row = value.getStruct("after");
        return value.getString("op") + ":" + row.get("ID") + ":" + row.get("DATA");
    }
}
