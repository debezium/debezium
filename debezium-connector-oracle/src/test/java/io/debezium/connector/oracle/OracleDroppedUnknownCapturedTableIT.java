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

import org.apache.kafka.connect.source.SourceRecord;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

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
 * Tests a table that the connector captures, which is dropped before the connector mined its changes. LogMiner then
 * reports the changes as {@code BIN$...} or {@code UNKNOWN.OBJ# <id>} with a dictionary mismatch status.
 * <p>
 * The connector must never skip such changes of a captured table and report it as a table that is not captured:
 * it either stops, or it keeps running without a warning that says what was skipped. This test pins that down
 * for the filters that accept the names LogMiner uses for a dropped table.
 */
@SkipWhenAdapterNameIsNot(value = SkipWhenAdapterNameIsNot.AdapterName.ANY_LOGMINER, reason = "Applies to LogMiner only")
@SkipWhenLogMiningStrategyIs(value = SkipWhenLogMiningStrategyIs.Strategy.HYBRID, reason = "The hybrid strategy resolves dropped tables on its own")
public class OracleDroppedUnknownCapturedTableIT extends AbstractAsyncEngineConnectorTest {

    enum Filter {
        EXCLUDE_LIST,
        INCLUDE_LIST_WITH_LOOKAHEAD,
        SCHEMA_INCLUDE_LIST_AND_TABLE_EXCLUDE_LIST,
        INCLUDE_PATTERN_QUERY_FILTER_NONE,
        INCLUDE_PATTERN_QUERY_FILTER_REGEX
    }

    private static final String RANGE_PARTITIONS = " PARTITION BY RANGE (id) "
            + "(PARTITION p1 VALUES LESS THAN (100), PARTITION p2 VALUES LESS THAN (MAXVALUE))";
    private static final String RANGE_HASH_SUBPARTITIONS = " PARTITION BY RANGE (id) SUBPARTITION BY HASH (id) SUBPARTITIONS 2 "
            + "(PARTITION p1 VALUES LESS THAN (100), PARTITION p2 VALUES LESS THAN (MAXVALUE))";

    private static final String STOP_MESSAGE = "Oracle LogMiner is unable to re-construct the SQL for '";
    private static final String LOOKUP_FAILED_MESSAGE = "Cannot find the original table of";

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
        for (String table : new String[]{ "dbz_keep", "dbz_new_1", "dbz_tmp_renamed" }) {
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
    @FixFor("debezium/dbz#3364")
    public void shouldHandleCapturedTableDroppedToRecycleBinBeforeItWasKnown(Filter filter) throws Exception {
        verify(filter, false, false);
    }

    @ParameterizedTest
    @EnumSource(Filter.class)
    @FixFor("debezium/dbz#3364")
    public void shouldHandleCapturedTableDroppedWithPurgeBeforeItWasKnown(Filter filter) throws Exception {
        verify(filter, true, false);
    }

    @ParameterizedTest
    @EnumSource(Filter.class)
    @FixFor("debezium/dbz#3364")
    public void shouldHandleCapturedTableDroppedToRecycleBinWhileConnectorWasDown(Filter filter) throws Exception {
        verify(filter, false, true);
    }

    @ParameterizedTest
    @EnumSource(Filter.class)
    @FixFor("debezium/dbz#3364")
    public void shouldHandleCapturedTableDroppedWithPurgeWhileConnectorWasDown(Filter filter) throws Exception {
        verify(filter, true, true);
    }

    /**
     * The recycle bin has only the last name of the table, which is not captured, but the changes are from the time
     * when the table was captured. The connector must not skip them, so it stops.
     */
    @ParameterizedTest
    @EnumSource(value = Filter.class, names = { "EXCLUDE_LIST", "INCLUDE_LIST_WITH_LOOKAHEAD", "SCHEMA_INCLUDE_LIST_AND_TABLE_EXCLUDE_LIST" })
    @FixFor("debezium/dbz#3364")
    public void shouldNotSkipChangesOfCapturedTableRenamedToExcludedNameAndDropped(Filter filter) throws Exception {
        verifyRenamed(filter, "", false);
    }

    /**
     * Once the connector read the rename the table is no longer captured, so its changes must not stop the connector.
     */
    @ParameterizedTest
    @EnumSource(value = Filter.class, names = { "EXCLUDE_LIST", "INCLUDE_LIST_WITH_LOOKAHEAD", "SCHEMA_INCLUDE_LIST_AND_TABLE_EXCLUDE_LIST" })
    @FixFor("debezium/dbz#3364")
    public void shouldSkipChangesOfRenamedTableDroppedAfterTheRenameWasRead(Filter filter) throws Exception {
        verifyRenamed(filter, "", true);
    }

    /**
     * The changes of a partitioned table have the object ids of its partitions or subpartitions.
     */
    @ParameterizedTest
    @ValueSource(strings = { RANGE_PARTITIONS, RANGE_HASH_SUBPARTITIONS })
    @FixFor("debezium/dbz#3364")
    @SkipOnDatabaseOption(value = "Partitioning", enabled = false)
    public void shouldNotSkipChangesOfPartitionedTableRenamedToExcludedNameAndDropped(String partitions) throws Exception {
        verifyRenamed(Filter.EXCLUDE_LIST, partitions, false);
    }

    @ParameterizedTest
    @ValueSource(strings = { RANGE_PARTITIONS, RANGE_HASH_SUBPARTITIONS })
    @FixFor("debezium/dbz#3364")
    @SkipOnDatabaseOption(value = "Partitioning", enabled = false)
    public void shouldSkipChangesOfRenamedPartitionedTableDroppedAfterTheRenameWasRead(String partitions) throws Exception {
        verifyRenamed(Filter.EXCLUDE_LIST, partitions, true);
    }

    private void verifyRenamed(Filter filter, String partitions, boolean renameRead) throws Exception {
        connection.execute("CREATE TABLE dbz_new_1 (id numeric(9,0) primary key, data varchar2(50))" + partitions);
        TestHelper.streamTable(connection, "dbz_new_1");

        final Configuration config = getConfig(filter);
        start(OracleConnector.class, config);
        assertConnectorIsRunning();
        waitForStreamingRunning(TestHelper.CONNECTOR_NAME, TestHelper.SERVER_NAME);

        if (renameRead) {
            connection.execute("ALTER TABLE dbz_new_1 RENAME TO dbz_tmp_renamed");
        }
        // The change of the other table is after the rename, so the rename was read once it arrives
        connection.execute("INSERT INTO dbz_keep VALUES (1, 'before')");
        connection.execute("COMMIT");
        assertThat(waitForKeepRecords(1)).hasSize(1);
        stopConnector();

        connection.execute("INSERT INTO " + (renameRead ? "dbz_tmp_renamed" : "dbz_new_1") + " VALUES (1, 'x')");
        connection.execute("COMMIT");
        if (!renameRead) {
            connection.execute("ALTER TABLE dbz_new_1 RENAME TO dbz_tmp_renamed");
        }
        connection.execute("DROP TABLE dbz_tmp_renamed");
        connection.execute("INSERT INTO dbz_keep VALUES (2, 'after-drop')");
        connection.execute("COMMIT");

        final LogInterceptor logInterceptor = new LogInterceptor(AbstractLogMinerStreamingChangeEventSource.class);
        start(OracleConnector.class, config);
        if (renameRead) {
            assertThat(waitForKeepRecords(1)).hasSize(1);
            assertConnectorIsRunning();
            assertThat(logInterceptor.containsWarnMessage("Skipping changes of table")).isTrue();
        }
        else {
            Awaitility.await()
                    .atMost(Duration.ofSeconds(90))
                    .pollInSameThread()
                    .until(() -> !isRunning());
            assertThat(isRunning()).isFalse();
            // it stopped because of the dictionary mismatch
            assertThat(logInterceptor.containsErrorMessage(STOP_MESSAGE)).isTrue();
            assertThat(logInterceptor.containsWarnMessage("Skipping changes of table")).isFalse();
        }
        // a failed lookup in the recycle bin would stop the connector too
        assertThat(logInterceptor.containsWarnMessage(LOOKUP_FAILED_MESSAGE)).isFalse();
    }

    private List<SourceRecord> waitForKeepRecords(int count) throws Exception {
        final List<SourceRecord> records = new ArrayList<>();
        Awaitility.await()
                .atMost(Duration.ofSeconds(90))
                .pollInSameThread()
                .until(() -> {
                    consumeAvailableRecords(record -> {
                        if (record.topic().endsWith("DBZ_KEEP")) {
                            records.add(record);
                        }
                    });
                    return records.size() >= count || !isRunning();
                });
        return records;
    }

    /**
     * The connector must stop when the filter accepts the name of the dropped table: the names are
     * {@code BIN$...} for the recycle bin, and {@code UNKNOWN.OBJ# <id>} for a purged table, which only a filter
     * without a restriction of the schema accepts.
     */
    private static boolean expectConnectorToStop(Filter filter, boolean purge) {
        return switch (filter) {
            case EXCLUDE_LIST -> true;
            case INCLUDE_LIST_WITH_LOOKAHEAD, SCHEMA_INCLUDE_LIST_AND_TABLE_EXCLUDE_LIST -> !purge;
            case INCLUDE_PATTERN_QUERY_FILTER_NONE, INCLUDE_PATTERN_QUERY_FILTER_REGEX -> false;
        };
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

    private static Configuration getConfig(Filter filter) {
        Configuration.Builder builder = TestHelper.defaultConfig();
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
        return builder.build();
    }

    private void verify(Filter filter, boolean purge, boolean tableReadBeforeItWasDropped) throws Exception {
        final Configuration config = getConfig(filter);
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
        Awaitility.await()
                .atMost(Duration.ofSeconds(90))
                .pollInSameThread()
                .until(() -> {
                    consumeAvailableRecords(all::add);
                    return all.stream().anyMatch(r -> r.topic().endsWith("DBZ_KEEP")) || !isRunning();
                });
        // Nothing announces that no more records come, so give an unexpected one some time to arrive
        Thread.sleep(3_000);
        consumeAvailableRecords(all::add);

        final boolean running = isRunning();
        final long newTableEvents = all.stream().filter(r -> r.topic().endsWith("DBZ_NEW_1")).count();
        final boolean skipWarning = logInterceptor.getLoggingEvents("Skipping changes of table").stream()
                .anyMatch(e -> e.getFormattedMessage().contains("DBZ_NEW_1"));

        // Whatever the connector does, it must not skip a captured table and say that the table is not captured
        assertThat(skipWarning).as("warning that the captured table is skipped").isFalse();
        assertThat(logInterceptor.containsWarnMessage(LOOKUP_FAILED_MESSAGE)).as("failed lookup in the recycle bin").isFalse();
        if (expectConnectorToStop(filter, purge)) {
            assertThat(running).as("connector is running").isFalse();
            assertThat(logInterceptor.containsErrorMessage(STOP_MESSAGE)).as("stopped because of the dictionary mismatch").isTrue();
        }
        else {
            // The changes are lost without a failure: they are not mined at all, or filtered out as the name of an
            // unknown owner. This is not what a user wants, it is what the connector does today.
            assertThat(running).as("connector is running").isTrue();
            assertThat(newTableEvents).as("events of the dropped table").isZero();
            assertThat(all.stream().filter(r -> r.topic().endsWith("DBZ_KEEP"))).isNotEmpty();
        }
    }
}
