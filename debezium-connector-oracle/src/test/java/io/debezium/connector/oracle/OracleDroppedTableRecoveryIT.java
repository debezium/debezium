/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.StandardOpenOption;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.source.SourceRecord;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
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
import io.debezium.relational.RelationalDatabaseConnectorConfig;
import io.debezium.relational.history.SchemaHistory;

/**
 * Tests of {@code log.mining.dropped.table.recovery}: changes of a captured table that was dropped (to the recycle
 * bin, or purged) before the connector mined its redo. The table is captured by an include list that names it, so
 * LogMiner's query filter would drop the changes of the dropped table, which LogMiner no longer names after the DROP
 * ({@code BIN$...} or {@code UNKNOWN.OBJ# <id>}), unless the option is enabled.
 * <ul>
 * <li>option disabled (default): the changes are lost, the connector keeps running (the behavior of the
 * 'online_catalog' strategy without the option),</li>
 * <li>option enabled: the changes are emitted, except for tables with LOB columns, whose changes are skipped with
 * a warning.</li>
 * </ul>
 */
@SkipWhenAdapterNameIsNot(value = SkipWhenAdapterNameIsNot.AdapterName.ANY_LOGMINER, reason = "Applies to LogMiner only")
@SkipWhenLogMiningStrategyIs(value = SkipWhenLogMiningStrategyIs.Strategy.HYBRID, reason = "Hybrid strategy always resolves dropped tables")
public class OracleDroppedTableRecoveryIT extends AbstractAsyncEngineConnectorTest {

    private static OracleConnection connection;

    /** Ids of the rows that only advance the offset, unique within a test. */
    private final AtomicInteger advanceId = new AtomicInteger(100);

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
    void before() throws Exception {
        setConsumeTimeout(TestHelper.defaultMessageConsumerPollTimeout(), TimeUnit.SECONDS);
        initializeConnectorTestFramework();
        java.nio.file.Files.deleteIfExists(TestHelper.SCHEMA_HISTORY_PATH);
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
        for (String t : new String[]{ "dbz_keep", "dbz_cap", "dbz_other" }) {
            try {
                connection.execute("DROP TABLE " + t + " PURGE");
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

    /** How the captured table is included and how LogMiner's query filter is set */
    enum Filter {
        /** An include list that names the tables, LogMiner's query filter in regex mode. */
        EXPLICIT_REGEX("DEBEZIUM\\.DBZ_KEEP,DEBEZIUM\\.DBZ_CAP", "regex"),
        /** An include list that names the tables, LogMiner's query filter in in mode. */
        EXPLICIT_IN("DEBEZIUM\\.DBZ_KEEP,DEBEZIUM\\.DBZ_CAP", "in"),
        /** An include list of the whole schema, no query filter. */
        SCHEMA_NO_QUERY_FILTER("DEBEZIUM\\..*", "none"),
        /** An include list of the whole schema, LogMiner's query filter in regex mode. */
        SCHEMA_REGEX("DEBEZIUM\\..*", "regex");

        private final String includeList;
        private final String queryFilterMode;

        Filter(String includeList, String queryFilterMode) {
            this.includeList = includeList;
            this.queryFilterMode = queryFilterMode;
        }
    }

    private Filter filter = Filter.EXPLICIT_REGEX;

    /** The rows before the updates of the captured table that were read last */
    private final List<String> updatedRows = new ArrayList<>();

    private Configuration.Builder config(boolean recovery, boolean lob) {
        Configuration.Builder b = TestHelper.defaultConfig()
                .with(OracleConnectorConfig.TABLE_INCLUDE_LIST, filter.includeList)
                .with(OracleConnectorConfig.LOG_MINING_QUERY_FILTER_MODE, filter.queryFilterMode);
        if (recovery) {
            b = b.with(OracleConnectorConfig.LOG_MINING_DROPPED_TABLE_RECOVERY, true);
        }
        if (lob) {
            b = b.with(OracleConnectorConfig.LOB_ENABLED, true);
        }
        return b;
    }

    private static String fmt(SourceRecord r) {
        final Struct v = (Struct) r.value();
        final String op = v.getString("op");
        final Struct row = "d".equals(op) ? v.getStruct("before") : v.getStruct("after");
        return op + ":" + fmtRow(row);
    }

    private static String fmtRow(Struct row) {
        final StringBuilder sb = new StringBuilder();
        for (Field f : row.schema().fields()) {
            Object o = row.get(f);
            if (o instanceof ByteBuffer) {
                o = "bytes[" + ((ByteBuffer) o).remaining() + "]";
            }
            sb.append(f.name().toLowerCase()).append('=').append(o).append(' ');
        }
        return sb.toString().trim();
    }

    /**
     * The captured table is created and the connector is started once, so the offset is stored, then the connector is
     * stopped and the table is changed and dropped.
     */
    private void prepare(String ddl, boolean recovery, boolean lob) throws Exception {
        connection.execute(ddl);
        TestHelper.streamTable(connection, "dbz_cap");

        final Configuration config = config(recovery, lob).build();
        start(OracleConnector.class, config);
        assertConnectorIsRunning();
        waitForStreamingRunning(TestHelper.CONNECTOR_NAME, TestHelper.SERVER_NAME);
        connection.execute("INSERT INTO dbz_cap (id, data) VALUES (1, 'init')");
        connection.execute("COMMIT");
        assertThat(consumeRecordsByTopic(1).recordsForTopic("server1.DEBEZIUM.DBZ_CAP")).hasSize(1);
        waitForStoredOffsetPast(config, TestHelper.getCurrentScn());
        stopConnector();
    }

    /** Stream changes of the other captured table until the stored offset, from which the next start reads, is past the SCN. */
    private void waitForStoredOffsetPast(Configuration config, Scn scn) {
        Awaitility.await()
                .atMost(Duration.ofMinutes(2))
                .pollInterval(Duration.ofSeconds(1))
                .pollInSameThread()
                // the running engine can be writing the offset file while it is read
                .ignoreException(ConnectException.class)
                .until(() -> {
                    connection.execute("INSERT INTO dbz_keep VALUES (" + advanceId.getAndIncrement() + ", 'advance')");
                    connection.execute("COMMIT");
                    consumeRecordsByTopic(1);
                    return storedOffsetScn(config).compareTo(scn) > 0;
                });
    }

    private Scn storedOffsetScn(Configuration config) {
        final Map<String, Object> offset = readLastCommittedOffset(config,
                new OraclePartition(TestHelper.SERVER_NAME, TestHelper.DATABASE).getSourcePartition());
        return offset == null || offset.get(SourceInfo.SCN_KEY) == null ? Scn.NULL : Scn.valueOf(offset.get(SourceInfo.SCN_KEY).toString());
    }

    /**
     * Opens a transaction in the other session and streams until the stored offset is at its start, so that every later
     * start reads the redo from there while the transaction is open, independent of the mining windows.
     *
     * @return the start SCN of the transaction
     */
    private Scn openTransactionAndStoreOffsetAtItsStart(OracleConnection other, Configuration config) throws Exception {
        other.executeWithoutCommitting("INSERT INTO dbz_keep VALUES (31, 'open-tx')");
        final String sessionId = other.queryAndMap("SELECT SYS_CONTEXT('USERENV', 'SID') FROM dual", rs -> {
            rs.next();
            return rs.getString(1);
        });
        final Scn startScn;
        try (OracleConnection admin = TestHelper.adminConnection(true)) {
            startScn = admin.queryAndMap("SELECT t.start_scn FROM v$transaction t JOIN v$session s ON t.ses_addr = s.saddr "
                    + "WHERE s.sid = " + sessionId, rs -> {
                        assertThat(rs.next()).isTrue();
                        return Scn.valueOf(rs.getString(1));
                    });
        }
        start(OracleConnector.class, config);
        assertConnectorIsRunning();
        waitForStreamingRunning(TestHelper.CONNECTOR_NAME, TestHelper.SERVER_NAME);
        // the offset is at the start SCN of the oldest transaction, or one before it
        waitForStoredOffsetPast(config, startScn.subtract(Scn.valueOf(2)));
        stopConnector();
        return startScn;
    }

    private List<String> runAndCollect(Configuration config, AtomicReference<String> completion) throws Exception {
        return runAndCollect(config, completion, 999);
    }

    private List<String> runAndCollect(Configuration config, AtomicReference<String> completion, int markerId) throws Exception {
        start(OracleConnector.class, config, (success, message, error) -> {
            completion.set(success ? "STOPPED ok" : "FAILED " + message + " " + (error == null ? "" : error.getMessage()));
        });
        final List<SourceRecord> all = new ArrayList<>();
        Awaitility.await()
                .atMost(Duration.ofSeconds(90))
                .pollInSameThread()
                .until(() -> {
                    consumeAvailableRecords(all::add);
                    return completion.get() != null
                            || all.stream().anyMatch(r -> r.topic().endsWith("DBZ_KEEP") && fmt(r).contains("id=" + markerId + " "));
                });
        // Nothing announces that no more records come, so give an unexpected one some time to arrive
        Thread.sleep(2_000);
        consumeAvailableRecords(all::add);
        final List<String> captured = new ArrayList<>();
        updatedRows.clear();
        for (SourceRecord r : all) {
            // a delete is followed by a tombstone
            if (r.topic().endsWith("DBZ_CAP") && r.value() != null) {
                captured.add(fmt(r));
                if ("u".equals(((Struct) r.value()).getString("op"))) {
                    updatedRows.add(fmtRow(((Struct) r.value()).getStruct("before")));
                }
            }
        }
        return captured;
    }

    /** Captured events of the running connector, up to the marker */
    private List<String> runningUntilMarker(AtomicReference<String> completion, int markerId) throws Exception {
        final List<SourceRecord> all = new ArrayList<>();
        Awaitility.await()
                .atMost(Duration.ofSeconds(90))
                .pollInSameThread()
                .until(() -> {
                    consumeAvailableRecords(all::add);
                    return completion.get() != null
                            || all.stream().anyMatch(r -> r.topic().endsWith("DBZ_KEEP") && fmt(r).contains("id=" + markerId + " "));
                });
        return all.stream().filter(r -> r.topic().endsWith("DBZ_CAP")).map(OracleDroppedTableRecoveryIT::fmt).toList();
    }

    private void changeAndDrop(boolean purge) throws SQLException {
        connection.execute("INSERT INTO dbz_cap (id, data) VALUES (2, 'a2')");
        connection.execute("UPDATE dbz_cap SET data = 'u1' WHERE id = 1");
        connection.execute("INSERT INTO dbz_cap (id, data) VALUES (3, 'a3')");
        connection.execute("UPDATE dbz_cap SET data = 'u2' WHERE id = 2");
        connection.execute("DELETE FROM dbz_cap WHERE id = 3");
        connection.execute("COMMIT");
        connection.execute("DROP TABLE dbz_cap" + (purge ? " PURGE" : ""));
        connection.execute("INSERT INTO dbz_keep VALUES (999, 'marker')");
        connection.execute("COMMIT");
    }

    private static final String PLAIN_TABLE = "CREATE TABLE dbz_cap (id numeric(9,0) primary key, data varchar2(50))";
    private static final String LOB_TABLE = "CREATE TABLE dbz_cap (id numeric(9,0) primary key, data varchar2(50), content blob)";

    // ---- option enabled --------------------------------------------------------------------------------------

    @ParameterizedTest
    @EnumSource(Filter.class)
    @FixFor("debezium/dbz#3365")
    public void shouldEmitChangesOfCapturedTableDroppedToRecycleBin(Filter filter) throws Exception {
        this.filter = filter;
        prepare(PLAIN_TABLE, true, false);
        changeAndDrop(false);
        final AtomicReference<String> completion = new AtomicReference<>();
        final List<String> events = runAndCollect(config(true, false).build(), completion);
        assertThat(completion.get()).isNull();
        assertThat(events).containsExactly("c:id=2 data=a2", "u:id=1 data=u1", "c:id=3 data=a3", "u:id=2 data=u2", "d:id=3 data=a3");
        assertThat(updatedRows).containsExactly("id=1 data=init", "id=2 data=a2");
    }

    @ParameterizedTest
    @EnumSource(Filter.class)
    @FixFor("debezium/dbz#3365")
    public void shouldEmitChangesOfCapturedTableDroppedWithPurge(Filter filter) throws Exception {
        this.filter = filter;
        prepare(PLAIN_TABLE, true, false);
        changeAndDrop(true);
        final AtomicReference<String> completion = new AtomicReference<>();
        final List<String> events = runAndCollect(config(true, false).build(), completion);
        assertThat(completion.get()).isNull();
        assertThat(events).containsExactly("c:id=2 data=a2", "u:id=1 data=u1", "c:id=3 data=a3", "u:id=2 data=u2", "d:id=3 data=a3");
        assertThat(updatedRows).containsExactly("id=1 data=init", "id=2 data=a2");
    }

    /**
     * The changes of a partitioned table have the object ids of its partitions or subpartitions, the recycle bin
     * gives the object id of the table. The changes are resolved under the name that the table had.
     */
    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    @FixFor("debezium/dbz#3365")
    @SkipOnDatabaseOption(value = "Partitioning", enabled = false)
    public void shouldEmitChangesOfPartitionedTableDroppedToRecycleBin(boolean rename) throws Exception {
        recoverPartitionedTable("", rename);
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    @FixFor("debezium/dbz#3365")
    @SkipOnDatabaseOption(value = "Partitioning", enabled = false)
    public void shouldEmitChangesOfSubpartitionedTableDroppedToRecycleBin(boolean rename) throws Exception {
        recoverPartitionedTable(" SUBPARTITION BY HASH (id) SUBPARTITIONS 2", rename);
    }

    private void recoverPartitionedTable(String subpartitions, boolean rename) throws Exception {
        prepare(PLAIN_TABLE + " PARTITION BY RANGE (id)" + subpartitions
                + " (PARTITION p1 VALUES LESS THAN (3), PARTITION p2 VALUES LESS THAN (MAXVALUE))", true, false);
        changeCapturedTable();
        if (rename) {
            connection.execute("ALTER TABLE dbz_cap RENAME TO dbz_other");
        }
        connection.execute("DROP TABLE " + (rename ? "dbz_other" : "dbz_cap"));
        markerAndCollectAndAssert("c:id=2 data=a2", "u:id=1 data=u1", "c:id=3 data=a3");
    }

    /**
     * A table that is not captured is renamed to a captured name and dropped. Its object id is not known until the
     * connector reads the rename, so the change before it is skipped with a warning and the change after it is emitted.
     * The connector does not follow {@code RENAME a TO b}, then both changes are skipped. The loss must not be silent.
     */
    @ParameterizedTest
    @CsvSource({ "ALTER TABLE dbz_other RENAME TO dbz_cap, true", "RENAME dbz_other TO dbz_cap, false" })
    @FixFor("debezium/dbz#3365")
    public void shouldNotLoseSilentlyChangesOfTableRenamedToCapturedNameAndDropped(String rename, boolean emitted) throws Exception {
        connection.execute("CREATE TABLE dbz_other (id numeric(9,0) primary key, data varchar2(50))");
        TestHelper.streamTable(connection, "dbz_other");
        final String objectId = connection.queryAndMap("SELECT object_id FROM user_objects WHERE object_name = 'DBZ_OTHER'",
                rs -> rs.next() ? rs.getString(1) : null);
        final Configuration config = config(true, false)
                .with(SchemaHistory.STORE_ONLY_CAPTURED_TABLES_DDL, false)
                .build();
        start(OracleConnector.class, config);
        assertConnectorIsRunning();
        waitForStreamingRunning(TestHelper.CONNECTOR_NAME, TestHelper.SERVER_NAME);
        waitForStoredOffsetPast(config, TestHelper.getCurrentScn());
        stopConnector();

        connection.execute("INSERT INTO dbz_other VALUES (1, 'before-rename')");
        connection.execute("COMMIT");
        connection.execute(rename);
        connection.execute("INSERT INTO dbz_cap VALUES (2, 'after-rename')");
        connection.execute("COMMIT");
        connection.execute("DROP TABLE dbz_cap");
        connection.execute("INSERT INTO dbz_keep VALUES (999, 'marker')");
        connection.execute("COMMIT");

        final LogInterceptor logInterceptor = new LogInterceptor(AbstractLogMinerStreamingChangeEventSource.class);
        final AtomicReference<String> completion = new AtomicReference<>();
        final List<String> events = runAndCollect(config, completion);
        assertThat(completion.get()).isNull();
        assertThat(events).containsExactlyElementsOf(emitted ? List.of("c:id=2 data=after-rename") : List.of());
        assertThat(logInterceptor.getLogEntriesThatContainsMessage("Failed to resolve a table for object id " + objectId)).hasSize(1);
        assertThat(logInterceptor.containsWarnMessage("a table that was renamed to a captured name")).isTrue();
    }

    /** The rows of an index-organized table are in its index. A partitioned one does not go to the recycle bin. */
    @ParameterizedTest
    @ValueSource(strings = { "ORGANIZATION INDEX", "ORGANIZATION INDEX INCLUDING id OVERFLOW" })
    @FixFor("debezium/dbz#3365")
    public void shouldSkipWithWarningChangesOfDroppedIndexOrganizedTable(String organization) throws Exception {
        prepare(PLAIN_TABLE + " " + organization, true, false);
        changeCapturedTable();
        connection.execute("DROP TABLE dbz_cap");
        connection.execute("INSERT INTO dbz_keep VALUES (999, 'marker')");
        connection.execute("COMMIT");
        assertChangesNotRecovered(config(true, false).build(), "it is index-organized");
    }

    /**
     * The DBZ-4842 scenario (OracleConnectorIT#shouldRestartAfterCapturedTableIsDroppedWhileConnectorDown), where the
     * captured table is dropped while the connector is down: with the option the insert is not lost.
     */
    @Test
    @FixFor("debezium/dbz#3365")
    public void shouldRestartAfterCapturedTableIsDroppedWhileConnectorDownWithRecovery() throws Exception {
        restartAfterDropWhileConnectorDown(false);
    }

    @Test
    @FixFor("debezium/dbz#3365")
    public void shouldRestartAfterCapturedTableIsPurgedWhileConnectorDownWithRecovery() throws Exception {
        restartAfterDropWhileConnectorDown(true);
    }

    private void restartAfterDropWhileConnectorDown(boolean purge) throws Exception {
        prepare(PLAIN_TABLE, true, false);
        connection.execute("INSERT INTO dbz_cap (id, data) VALUES (2, 'Test')");
        connection.execute("COMMIT");
        connection.execute("DROP TABLE dbz_cap" + (purge ? " PURGE" : ""));
        connection.execute("INSERT INTO dbz_keep VALUES (999, 'marker')");
        connection.execute("COMMIT");
        final AtomicReference<String> completion = new AtomicReference<>();
        final List<String> events = runAndCollect(config(true, false).build(), completion);
        assertThat(completion.get()).isNull();
        assertThat(events).containsExactly("c:id=2 data=Test");
    }

    private void changeCapturedTable() throws SQLException {
        connection.execute("INSERT INTO dbz_cap (id, data) VALUES (2, 'a2')");
        connection.execute("UPDATE dbz_cap SET data = 'u1' WHERE id = 1");
        connection.execute("INSERT INTO dbz_cap (id, data) VALUES (3, 'a3')");
        connection.execute("COMMIT");
    }

    private void markerAndCollectAndAssert(String... expected) throws Exception {
        connection.execute("INSERT INTO dbz_keep VALUES (999, 'marker')");
        connection.execute("COMMIT");
        final AtomicReference<String> completion = new AtomicReference<>();
        final List<String> events = runAndCollect(config(true, false).build(), completion);
        assertThat(completion.get()).isNull();
        assertThat(events).containsExactly(expected);
    }

    /** The table is dropped and the recycle bin is purged, so the redo names the table by its object id only. */
    @Test
    @FixFor("debezium/dbz#3365")
    public void shouldEmitChangesOfCapturedTableWhenRecycleBinIsPurgedAfterDrop() throws Exception {
        prepare(PLAIN_TABLE, true, false);
        changeCapturedTable();
        connection.execute("DROP TABLE dbz_cap");
        connection.execute("PURGE RECYCLEBIN");
        markerAndCollectAndAssert("c:id=2 data=a2", "u:id=1 data=u1", "c:id=3 data=a3");
    }

    /** The table is dropped while a transaction of another session, which started before, is still open. */
    @Test
    @FixFor("debezium/dbz#3365")
    public void shouldEmitChangesOfCapturedTableDroppedWhileAnotherTransactionIsOpen() throws Exception {
        prepare(PLAIN_TABLE, true, false);
        changeCapturedTable();
        try (OracleConnection other = TestHelper.testConnection()) {
            other.executeWithoutCommitting("INSERT INTO dbz_keep VALUES (31, 'open-tx')");
            connection.execute("DROP TABLE dbz_cap");
            connection.execute("INSERT INTO dbz_keep VALUES (999, 'marker')");
            connection.execute("COMMIT");
            other.execute("COMMIT");
        }
        final AtomicReference<String> completion = new AtomicReference<>();
        final List<String> events = runAndCollect(config(true, false).build(), completion);
        assertThat(completion.get()).isNull();
        assertThat(events).containsExactly("c:id=2 data=a2", "u:id=1 data=u1", "c:id=3 data=a3");
    }

    /** The table is dropped and created again under the same name, which is a different object. */
    @Test
    @FixFor("debezium/dbz#3365")
    public void shouldEmitChangesOfCapturedTableAndOfTableCreatedAgainWithSameName() throws Exception {
        prepare(PLAIN_TABLE, true, false);
        changeCapturedTable();
        connection.execute("DROP TABLE dbz_cap");
        connection.execute(PLAIN_TABLE);
        TestHelper.streamTable(connection, "dbz_cap");
        connection.execute("INSERT INTO dbz_cap (id, data) VALUES (10, 'recreated')");
        connection.execute("COMMIT");
        markerAndCollectAndAssert("c:id=2 data=a2", "u:id=1 data=u1", "c:id=3 data=a3", "c:id=10 data=recreated");
    }

    // ---- dropped table that the connector does not know ----------------------------------------------------------

    /**
     * A table that is not captured is created, changed and purged while the connector is down, between the changes of the
     * captured table. LogMiner reports its changes as {@code UNKNOWN.OBJ# <id>}, which cannot be attributed to a table.
     *
     * @return the object id of the purged table
     */
    private String changeAndPurgeUnknownTable() throws SQLException {
        connection.execute("CREATE TABLE dbz_other (id numeric(9,0) primary key, data varchar2(50))");
        TestHelper.streamTable(connection, "dbz_other");
        final String objectId = connection.queryAndMap("SELECT object_id FROM user_objects WHERE object_name = 'DBZ_OTHER'",
                rs -> rs.next() ? rs.getString(1) : null);
        connection.execute("INSERT INTO dbz_other VALUES (1, 'x')");
        connection.execute("INSERT INTO dbz_other VALUES (2, 'y')");
        connection.execute("UPDATE dbz_other SET data = 'z' WHERE id = 1");
        connection.execute("COMMIT");
        changeCapturedTable();
        connection.execute("DROP TABLE dbz_other PURGE");
        connection.execute("INSERT INTO dbz_keep VALUES (999, 'marker')");
        connection.execute("COMMIT");
        return objectId;
    }

    @Test
    @FixFor("debezium/dbz#3365")
    public void shouldWarnOnceAndKeepRunningForDroppedUnknownTable() throws Exception {
        prepare(PLAIN_TABLE, true, false);
        final String objectId = changeAndPurgeUnknownTable();
        // the default failure handling mode is fail, which does not apply to an object the connector does not know
        final Configuration config = config(true, false).build();
        final LogInterceptor logInterceptor = new LogInterceptor(AbstractLogMinerStreamingChangeEventSource.class);
        final AtomicReference<String> completion = new AtomicReference<>();
        assertThat(runAndCollect(config, completion)).containsExactly("c:id=2 data=a2", "u:id=1 data=u1", "c:id=3 data=a3");
        assertThat(completion.get()).isNull();
        assertThat(logInterceptor.getLogEntriesThatContainsMessage("Failed to resolve a table for object id " + objectId)).hasSize(1);
        assertThat(logInterceptor.containsWarnMessage("the change is skipped")).isTrue();

        // the next change of the captured table arrives, also after a restart
        connection.execute("INSERT INTO dbz_cap (id, data) VALUES (4, 'a4')");
        connection.execute("INSERT INTO dbz_keep VALUES (998, 'marker')");
        connection.execute("COMMIT");
        assertThat(runningUntilMarker(completion, 998)).containsExactly("c:id=4 data=a4");
        stopConnector();
        connection.execute("INSERT INTO dbz_cap (id, data) VALUES (5, 'a5')");
        connection.execute("INSERT INTO dbz_keep VALUES (997, 'marker')");
        connection.execute("COMMIT");
        final AtomicReference<String> restartCompletion = new AtomicReference<>();
        assertThat(runAndCollect(config, restartCompletion, 997)).containsExactly("c:id=5 data=a5");
        assertThat(restartCompletion.get()).isNull();
    }

    // ---- restart while an older transaction is open ----------------------------------------------------------------

    /**
     * A transaction that started before the changes of the captured table stays open, so after a restart the connector
     * reads the redo of the recovered changes again. The changes that were emitted are not emitted again, the
     * connector keeps running with the default failure handling mode.
     */
    @Test
    @FixFor("debezium/dbz#3365")
    public void shouldKeepRunningAfterRestartWithOlderTransactionOpenAfterRecovery() throws Exception {
        prepare(PLAIN_TABLE, true, false);
        try (OracleConnection other = TestHelper.testConnection()) {
            other.executeWithoutCommitting("INSERT INTO dbz_keep VALUES (31, 'open-tx')");
            changeCapturedTable();
            connection.execute("DROP TABLE dbz_cap PURGE");
            connection.execute("INSERT INTO dbz_keep VALUES (999, 'marker')");
            connection.execute("COMMIT");

            final Configuration config = config(true, false).build();
            final AtomicReference<String> completion = new AtomicReference<>();
            assertThat(runAndCollect(config, completion)).containsExactly("c:id=2 data=a2", "u:id=1 data=u1", "c:id=3 data=a3");
            assertThat(completion.get()).isNull();
            stopConnector();

            connection.execute("INSERT INTO dbz_keep VALUES (998, 'marker')");
            connection.execute("COMMIT");
            final AtomicReference<String> restartCompletion = new AtomicReference<>();
            assertThat(runAndCollect(config, restartCompletion, 998)).isEmpty();
            assertThat(restartCompletion.get()).isNull();

            other.execute("COMMIT");
            connection.execute("INSERT INTO dbz_keep VALUES (997, 'marker')");
            connection.execute("COMMIT");
            assertThat(runningUntilMarker(restartCompletion, 997)).isEmpty();
            assertThat(restartCompletion.get()).isNull();
        }
    }

    /**
     * The connector is stopped, as by a crash, after it recorded the {@code DROP TABLE} in the schema history and
     * before it delivered any change of the dropped table, while an older transaction is open. After the restart the
     * table has to be known again, so that all its changes are emitted, possibly more than once.
     * <p>
     * The stored offset is at the start of the older transaction before the table is changed, so the restart reads the
     * redo from there, and a history position of the {@code DROP TABLE} that is not the SCN of the drop would not be
     * newer than the offset.
     */
    @Test
    @FixFor("debezium/dbz#3365")
    public void shouldNotLoseChangesWhenStoppedAfterDropAndBeforeChangesAreDelivered() throws Exception {
        prepare(PLAIN_TABLE, true, false);
        try (OracleConnection other = TestHelper.testConnection()) {
            final Configuration config = config(true, false).build();
            final Scn transactionStartScn = openTransactionAndStoreOffsetAtItsStart(other, config);
            changeCapturedTable();
            final Scn scnBeforeDrop = TestHelper.getCurrentScn();
            connection.execute("DROP TABLE dbz_cap PURGE");
            connection.execute("INSERT INTO dbz_keep VALUES (999, 'marker')");
            connection.execute("COMMIT");

            // The record is not delivered and its offset is not stored, the engine stops instead
            start(OracleConnector.class, config, record -> {
                if (!record.topic().endsWith("DBZ_CAP")) {
                    return false;
                }
                Awaitility.await()
                        .atMost(Duration.ofSeconds(60))
                        .pollInSameThread()
                        .until(OracleDroppedTableRecoveryIT::isDropRecordedInSchemaHistory);
                return true;
            });
            Awaitility.await().atMost(Duration.ofSeconds(120)).until(() -> !isEngineRunning.get());
            assertThat(isDropRecordedInSchemaHistory()).isTrue();
            stopConnector();
            consumeAvailableRecords(record -> assertThat(record.topic()).doesNotEndWith("DBZ_CAP"));
            // the restart reads from the start of the older transaction, which is before the drop
            assertThat(storedOffsetScn(config)).isGreaterThanOrEqualTo(transactionStartScn.subtract(Scn.ONE)).isLessThan(scnBeforeDrop);

            final AtomicReference<String> completion = new AtomicReference<>();
            final List<String> events = runAndCollect(config, completion);
            assertThat(completion.get()).isNull();
            assertThat(events).containsSubsequence("c:id=2 data=a2", "u:id=1 data=u1", "c:id=3 data=a3");
            assertThat(events).containsOnly("c:id=2 data=a2", "u:id=1 data=u1", "c:id=3 data=a3");
            other.execute("COMMIT");
        }
    }

    /**
     * The connector is stopped before it delivered any change of a table that was dropped and created again. After the
     * restart the new table is captured. The changes of the old table can be skipped with a warning, as the new table
     * replaced it in the schema history.
     */
    @Test
    @FixFor("debezium/dbz#3365")
    public void shouldCaptureTableCreatedAgainWithSameNameAfterRestartAroundDrop() throws Exception {
        prepare(PLAIN_TABLE, true, false);
        try (OracleConnection other = TestHelper.testConnection()) {
            final Configuration config = config(true, false).build();
            openTransactionAndStoreOffsetAtItsStart(other, config);
            changeCapturedTable();
            connection.execute("DROP TABLE dbz_cap PURGE");
            connection.execute(PLAIN_TABLE);
            TestHelper.streamTable(connection, "dbz_cap");
            connection.execute("INSERT INTO dbz_cap (id, data) VALUES (10, 'recreated')");
            connection.execute("INSERT INTO dbz_keep VALUES (999, 'marker')");
            connection.execute("COMMIT");

            start(OracleConnector.class, config, record -> {
                if (!record.topic().endsWith("DBZ_CAP")) {
                    return false;
                }
                Awaitility.await()
                        .atMost(Duration.ofSeconds(60))
                        .pollInSameThread()
                        .until(OracleDroppedTableRecoveryIT::isTableCreatedAgainInSchemaHistory);
                return true;
            });
            Awaitility.await().atMost(Duration.ofSeconds(120)).until(() -> !isEngineRunning.get());
            stopConnector();
            consumeAvailableRecords(record -> assertThat(record.topic()).doesNotEndWith("DBZ_CAP"));

            final AtomicReference<String> completion = new AtomicReference<>();
            final List<String> events = runAndCollect(config, completion);
            assertThat(completion.get()).isNull();
            assertThat(events).contains("c:id=10 data=recreated");
            assertThat(events).isSubsetOf("c:id=2 data=a2", "u:id=1 data=u1", "c:id=3 data=a3", "c:id=10 data=recreated");
            other.execute("COMMIT");
        }
    }

    private static final String OTHER_STRUCTURE = "CREATE TABLE dbz_cap (id numeric(9,0) primary key, name varchar2(30), amount numeric(9,0))";

    /**
     * The drop was delivered before the restart, while an older transaction is open, so after the restart the table is
     * known again from the schema history. A table with the same name and another structure is created while the
     * connector is down.
     */
    @Test
    @FixFor("debezium/dbz#3365")
    public void shouldCaptureTableOfAnotherStructureCreatedAfterDeliveredDropAndRestart() throws Exception {
        prepare(PLAIN_TABLE, true, false);
        try (OracleConnection other = TestHelper.testConnection()) {
            final Configuration config = config(true, false).build();
            openTransactionAndStoreOffsetAtItsStart(other, config);
            changeCapturedTable();
            connection.execute("DROP TABLE dbz_cap PURGE");
            connection.execute("INSERT INTO dbz_keep VALUES (999, 'marker')");
            connection.execute("COMMIT");
            final AtomicReference<String> completion = new AtomicReference<>();
            assertThat(runAndCollect(config, completion)).containsExactly("c:id=2 data=a2", "u:id=1 data=u1", "c:id=3 data=a3");
            assertThat(completion.get()).isNull();
            stopConnector();

            connection.execute(OTHER_STRUCTURE);
            TestHelper.streamTable(connection, "dbz_cap");
            connection.execute("INSERT INTO dbz_cap (id, name, amount) VALUES (20, 'other', 7)");
            connection.execute("INSERT INTO dbz_keep VALUES (998, 'marker')");
            connection.execute("COMMIT");
            final AtomicReference<String> restartCompletion = new AtomicReference<>();
            assertThat(runAndCollect(config, restartCompletion, 998)).containsExactly("c:id=20 name=other amount=7");
            assertThat(restartCompletion.get()).isNull();
            other.execute("COMMIT");
        }
    }

    /** The new table was captured before the restart, so reading the old drop again must not remove it. */
    @Test
    @FixFor("debezium/dbz#3365")
    public void shouldKeepTableCreatedAgainWhenOldDropIsReadAfterRestart() throws Exception {
        prepare(PLAIN_TABLE, true, false);
        try (OracleConnection other = TestHelper.testConnection()) {
            final Configuration config = config(true, false).build();
            openTransactionAndStoreOffsetAtItsStart(other, config);
            connection.execute("DROP TABLE dbz_cap PURGE");
            connection.execute(OTHER_STRUCTURE);
            TestHelper.streamTable(connection, "dbz_cap");
            connection.execute("INSERT INTO dbz_cap (id, name, amount) VALUES (30, 'before', 1)");
            connection.execute("INSERT INTO dbz_keep VALUES (999, 'marker')");
            connection.execute("COMMIT");
            final AtomicReference<String> completion = new AtomicReference<>();
            assertThat(runAndCollect(config, completion)).containsExactly("c:id=30 name=before amount=1");
            assertThat(completion.get()).isNull();
            stopConnector();

            connection.execute("INSERT INTO dbz_cap (id, name, amount) VALUES (31, 'after', 2)");
            connection.execute("INSERT INTO dbz_keep VALUES (998, 'marker')");
            connection.execute("COMMIT");
            final AtomicReference<String> restartCompletion = new AtomicReference<>();
            assertThat(runAndCollect(config, restartCompletion, 998)).containsExactly("c:id=31 name=after amount=2");
            assertThat(restartCompletion.get()).isNull();
            other.execute("COMMIT");
        }
    }

    private static boolean isTableCreatedAgainInSchemaHistory() {
        try {
            final String history = java.nio.file.Files.readString(TestHelper.SCHEMA_HISTORY_PATH);
            final int drop = history.indexOf("DROP TABLE dbz_cap");
            return drop >= 0 && history.indexOf("CREATE TABLE dbz_cap", drop) > drop;
        }
        catch (IOException e) {
            return false;
        }
    }

    private static boolean isDropRecordedInSchemaHistory() {
        try {
            return java.nio.file.Files.readString(TestHelper.SCHEMA_HISTORY_PATH).contains("DROP TABLE dbz_cap");
        }
        catch (IOException e) {
            return false;
        }
    }

    // ---- option disabled (default) -----------------------------------------------------------------------------

    @Test
    @FixFor("debezium/dbz#3365")
    public void shouldLoseChangesOfDroppedCapturedTableWhenRecoveryIsDisabled() throws Exception {
        prepare(PLAIN_TABLE, false, false);
        changeAndDrop(true);
        final AtomicReference<String> completion = new AtomicReference<>();
        final List<String> events = runAndCollect(config(false, false).build(), completion);
        // the documented upstream behavior of 'online_catalog': nothing is emitted and the connector keeps running
        assertThat(completion.get()).isNull();
        assertThat(events).isEmpty();
    }

    // ---- tables with LOB columns ------------------------------------------------------------------------------------

    /**
     * Row 3 gets its LOB content through DBMS_LOB after the insert. For a table dropped before its redo is mined LogMiner
     * reports the LOB locator with the SQL_REDO "Dictionary Version Mismatch", which carries neither the row nor the column.
     */
    private void changeWithLobAndDrop() throws SQLException {
        connection.execute("INSERT INTO dbz_cap (id, data, content) VALUES (2, 'a2', EMPTY_BLOB())");
        connection.execute("UPDATE dbz_cap SET data = 'u1' WHERE id = 1");
        connection.execute("INSERT INTO dbz_cap (id, data, content) VALUES (3, 'a3', EMPTY_BLOB())");
        connection.execute("DECLARE l BLOB; BEGIN SELECT content INTO l FROM dbz_cap WHERE id = 3 FOR UPDATE; "
                + "DBMS_LOB.WRITEAPPEND(l, 8000, UTL_RAW.CAST_TO_RAW(RPAD('a', 8000, 'a'))); END;");
        connection.execute("UPDATE dbz_cap SET data = 'u2' WHERE id = 2");
        connection.execute("COMMIT");
        connection.execute("DROP TABLE dbz_cap PURGE");
        connection.execute("INSERT INTO dbz_keep VALUES (999, 'marker')");
        connection.execute("COMMIT");
    }

    /** With the option enabled the LOB changes of a table that is not dropped are emitted, the connector keeps running. */
    @Test
    @FixFor("debezium/dbz#3365")
    public void shouldEmitLobOfTableThatIsNotDroppedWhenRecoveryIsEnabled() throws Exception {
        prepare(LOB_TABLE, true, true);
        connection.execute("INSERT INTO dbz_cap (id, data, content) VALUES (2, 'a2', EMPTY_BLOB())");
        connection.execute("DECLARE l BLOB; BEGIN SELECT content INTO l FROM dbz_cap WHERE id = 2 FOR UPDATE; "
                + "DBMS_LOB.WRITEAPPEND(l, 8000, UTL_RAW.CAST_TO_RAW(RPAD('a', 8000, 'a'))); END;");
        connection.execute("COMMIT");
        connection.prepareUpdate("INSERT INTO dbz_cap (id, data, content) VALUES (3, 'a3', ?)", ps -> ps.setBytes(1, new byte[40_000]));
        connection.commit();
        connection.execute("INSERT INTO dbz_keep VALUES (999, 'marker')");
        connection.execute("COMMIT");
        final AtomicReference<String> completion = new AtomicReference<>();
        final List<String> events = runAndCollect(config(true, true).build(), completion);
        assertThat(completion.get()).isNull();
        // an empty LOB filled by DBMS_LOB is an insert followed by an update, the same as with the option disabled
        assertThat(events).containsExactly("c:id=2 data=a2 content=null", "u:id=2 data=a2 content=bytes[8000]", "c:id=3 data=a3 content=bytes[40000]");
    }

    @Test
    @FixFor("debezium/dbz#3365")
    public void shouldSkipWithWarningChangesOfDroppedCapturedTableWithLob() throws Exception {
        prepare(LOB_TABLE, true, true);
        changeWithLobAndDrop();
        final LogInterceptor logInterceptor = new LogInterceptor(AbstractLogMinerStreamingChangeEventSource.class);
        final AtomicReference<String> completion = new AtomicReference<>();
        final List<String> events = runAndCollect(config(true, true).build(), completion);
        assertThat(completion.get()).isNull();
        assertThat(events).isEmpty();
        assertThat(logInterceptor.getLogEntriesThatContainsMessage("so its changes are not recovered")).hasSize(1);

        // the connector keeps running
        connection.execute("INSERT INTO dbz_keep VALUES (998, 'marker')");
        connection.execute("COMMIT");
        assertThat(runningUntilMarker(completion, 998)).isEmpty();
        assertThat(completion.get()).isNull();
    }

    @Test
    @FixFor("debezium/dbz#3365")
    public void shouldNotChangeBehaviorForLobTableWhenRecoveryIsDisabled() throws Exception {
        prepare(LOB_TABLE, false, true);
        changeWithLobAndDrop();
        final AtomicReference<String> completion = new AtomicReference<>();
        final List<String> events = runAndCollect(config(false, true).build(), completion);
        assertThat(completion.get()).isNull();
        assertThat(events).isEmpty();
    }

    // ---- column numbers of the dropped table that the model does not have --------------------------------------

    private static final String WIDE_TABLE = "CREATE TABLE dbz_cap (id numeric(9,0) primary key, data varchar2(50), "
            + "mid varchar2(50), last varchar2(50))";
    private static final String NOT_NUMBERED = "its columns are not known to be numbered";
    private static final String ANOTHER_INCARNATION = "was not recorded in the current database incarnation";
    private static final String UNSUPPORTED_TYPE = "it has a column of a data type whose values cannot be read once the table is dropped";

    private void changeAndPurge(String... statements) throws SQLException {
        for (String statement : statements) {
            connection.execute(statement);
        }
        connection.execute("COMMIT");
        connection.execute("DROP TABLE dbz_cap PURGE");
        connection.execute("INSERT INTO dbz_keep VALUES (999, 'marker')");
        connection.execute("COMMIT");
    }

    private void assertChangesNotRecovered(Configuration config) throws Exception {
        assertChangesNotRecovered(config, NOT_NUMBERED);
    }

    private void assertChangesNotRecovered(Configuration config, String reason) throws Exception {
        final LogInterceptor logInterceptor = new LogInterceptor(AbstractLogMinerStreamingChangeEventSource.class);
        final AtomicReference<String> completion = new AtomicReference<>();
        assertThat(runAndCollect(config, completion)).isEmpty();
        assertThat(completion.get()).isNull();
        assertThat(logInterceptor.getLogEntriesThatContainsMessage(reason)).hasSize(1);
    }

    /** Stores an offset before the captured table exists, so its CREATE TABLE is read from the redo. */
    private void storeOffsetBeforeTableExists(Configuration config) throws Exception {
        start(OracleConnector.class, config);
        assertConnectorIsRunning();
        waitForStreamingRunning(TestHelper.CONNECTOR_NAME, TestHelper.SERVER_NAME);
        waitForStoredOffsetPast(config, TestHelper.getCurrentScn());
        stopConnector();
    }

    /** With a value behind the unused column the connector failed, with NULL it emitted values in the wrong columns. */
    @ParameterizedTest
    @ValueSource(strings = { "NULL", "'L2'" })
    @FixFor("debezium/dbz#3365")
    public void shouldNotRecoverTableAfterSetUnusedReadFromRedo(String last) throws Exception {
        prepare(WIDE_TABLE, true, false);
        connection.execute("ALTER TABLE dbz_cap SET UNUSED (data)");
        changeAndPurge("INSERT INTO dbz_cap (id, mid, last) VALUES (2, 'm2', " + last + ")");
        assertChangesNotRecovered(config(true, false).build());
    }

    @Test
    @FixFor("debezium/dbz#3365")
    public void shouldNotRecoverTableWithUnusedColumnAtSnapshot() throws Exception {
        connection.execute(WIDE_TABLE);
        connection.execute("ALTER TABLE dbz_cap SET UNUSED (mid)");
        TestHelper.streamTable(connection, "dbz_cap");
        final Configuration config = config(true, false).build();
        storeOffsetBeforeTableExists(config);
        changeAndPurge("INSERT INTO dbz_cap (id, data, last) VALUES (2, 'a2', 'L2')");
        assertChangesNotRecovered(config);
    }

    @Test
    @FixFor("debezium/dbz#3365")
    public void shouldNotRecoverTableAfterAddWithDefaultReadFromRedo() throws Exception {
        prepare(WIDE_TABLE, true, false);
        connection.execute("ALTER TABLE dbz_cap ADD (d1 varchar2(10) DEFAULT 'x')");
        connection.execute("ALTER TABLE dbz_cap ADD (d2 varchar2(10))");
        changeAndPurge("INSERT INTO dbz_cap (id, data, d2) VALUES (2, 'a2', 'D2')");
        assertChangesNotRecovered(config(true, false).build());
    }

    @Test
    @FixFor("debezium/dbz#3365")
    public void shouldNotRecoverTableWithAddedDefaultAtSnapshot() throws Exception {
        connection.execute(WIDE_TABLE);
        connection.execute("ALTER TABLE dbz_cap ADD (d1 varchar2(10) DEFAULT 'x')");
        connection.execute("ALTER TABLE dbz_cap ADD (d2 varchar2(10))");
        TestHelper.streamTable(connection, "dbz_cap");
        final Configuration config = config(true, false).build();
        storeOffsetBeforeTableExists(config);
        changeAndPurge("INSERT INTO dbz_cap (id, data, d2) VALUES (2, 'a2', 'D2')");
        assertChangesNotRecovered(config);
    }

    @Test
    @FixFor("debezium/dbz#3365")
    public void shouldNotRecoverTableCreatedWithInvisibleColumn() throws Exception {
        final Configuration config = config(true, false).build();
        storeOffsetBeforeTableExists(config);
        connection.execute("CREATE TABLE dbz_cap (id numeric(9,0) primary key, data varchar2(50) INVISIBLE, last varchar2(50))");
        TestHelper.streamTable(connection, "dbz_cap");
        changeAndPurge("INSERT INTO dbz_cap (id, data, last) VALUES (2, 'a2', 'L2')");
        assertChangesNotRecovered(config);
    }

    @Test
    @FixFor("debezium/dbz#3365")
    public void shouldNotRecoverTableAfterColumnWasMadeInvisibleAndVisible() throws Exception {
        prepare(WIDE_TABLE, true, false);
        connection.execute("ALTER TABLE dbz_cap MODIFY (data INVISIBLE)");
        connection.execute("ALTER TABLE dbz_cap MODIFY (data VISIBLE)");
        changeAndPurge("INSERT INTO dbz_cap (id, data, mid, last) VALUES (2, 'a2', 'm2', 'L2')");
        assertChangesNotRecovered(config(true, false).build());
    }

    /** An added column and a changed type keep the numbering, the changes are recovered. */
    @Test
    @FixFor("debezium/dbz#3365")
    public void shouldRecoverTableAfterAddAndModifyThatKeepColumnOrder() throws Exception {
        prepare(PLAIN_TABLE, true, false);
        connection.execute("ALTER TABLE dbz_cap ADD (extra varchar2(20))");
        connection.execute("ALTER TABLE dbz_cap MODIFY (data varchar2(100))");
        changeAndPurge("INSERT INTO dbz_cap (id, data, extra) VALUES (2, 'a2', 'e2')");
        final AtomicReference<String> completion = new AtomicReference<>();
        assertThat(runAndCollect(config(true, false).build(), completion)).containsExactly("c:id=2 data=a2 extra=e2");
        assertThat(completion.get()).isNull();
    }

    @Test
    @FixFor("debezium/dbz#3365")
    public void shouldNotRecoverTableAfterSetUnusedAndRestart() throws Exception {
        prepare(WIDE_TABLE, true, false);
        final Configuration config = config(true, false).build();
        connection.execute("ALTER TABLE dbz_cap SET UNUSED (data)");
        storeOffsetBeforeTableExists(config);
        changeAndPurge("INSERT INTO dbz_cap (id, mid) VALUES (2, 'm2')");
        assertChangesNotRecovered(config);
    }

    /** A schema history written without the information, as before the connector recorded it. */
    @Test
    @FixFor("debezium/dbz#3365")
    public void shouldNotRecoverTableWithoutRecordedColumnOrder() throws Exception {
        prepare(PLAIN_TABLE, true, false);
        final String history = java.nio.file.Files.readString(TestHelper.SCHEMA_HISTORY_PATH);
        assertThat(history).contains(",{\"name\":\"COLUMN_ORDER\",\"value\":\"MATCHES\"}");
        java.nio.file.Files.writeString(TestHelper.SCHEMA_HISTORY_PATH,
                history.replace(",{\"name\":\"COLUMN_ORDER\",\"value\":\"MATCHES\"}", ""));
        changeAndPurge("INSERT INTO dbz_cap (id, data) VALUES (2, 'a2')");
        assertChangesNotRecovered(config(true, false).build());
    }

    /**
     * RESETLOGS cannot be done in a test, so the incarnation that the history records for the object id is replaced,
     * or removed as in a history of a version that did not record it.
     */
    @ParameterizedTest
    @ValueSource(strings = { ",{\"name\":\"OBJECT_ID_INCARNATION\",\"value\":\"1:2000-01-01 00:00:00\"}", "" })
    @FixFor("debezium/dbz#3365")
    public void shouldNotRecoverTableRecordedInAnotherIncarnation(String recorded) throws Exception {
        prepare(PLAIN_TABLE, true, false);
        replaceRecordedIncarnation(recorded);
        changeAndPurge("INSERT INTO dbz_cap (id, data) VALUES (2, 'a2')");
        assertChangesNotRecovered(config(true, false).build(), ANOTHER_INCARNATION);
    }

    @Test
    @FixFor("debezium/dbz#3365")
    public void shouldRecoverTableAgainAfterAlterReadInCurrentIncarnation() throws Exception {
        prepare(PLAIN_TABLE, true, false);
        replaceRecordedIncarnation(",{\"name\":\"OBJECT_ID_INCARNATION\",\"value\":\"1:2000-01-01 00:00:00\"}");
        connection.execute("INSERT INTO dbz_cap (id, data) VALUES (2, 'a2')");
        connection.execute("COMMIT");
        connection.execute("ALTER TABLE dbz_cap ADD (extra varchar2(20))");
        changeAndPurge("INSERT INTO dbz_cap (id, data) VALUES (3, 'a3')");

        final AtomicReference<String> completion = new AtomicReference<>();
        assertThat(runAndCollect(config(true, false).build(), completion)).containsExactly("c:id=3 data=a3 extra=null");
        assertThat(completion.get()).isNull();
    }

    /** As after RESETLOGS: the history also has a lost table with the object id of the captured one */
    @Test
    @FixFor("debezium/dbz#3365")
    public void shouldRecoverTableWhenTableOfAnotherIncarnationHasTheSameObjectId() throws Exception {
        this.filter = Filter.SCHEMA_REGEX;
        prepare(PLAIN_TABLE, true, false);
        final List<String> history = java.nio.file.Files.readAllLines(TestHelper.SCHEMA_HISTORY_PATH);
        final String recorded = history.stream()
                .filter(line -> line.contains("DBZ_CAP") && line.contains("OBJECT_ID_INCARNATION"))
                .reduce((first, second) -> second)
                .orElseThrow();
        // appended as the last record, so it is the one that was registered last
        java.nio.file.Files.writeString(TestHelper.SCHEMA_HISTORY_PATH, recorded.replace("DBZ_CAP", "DBZ_LOST")
                .replaceAll("(\"name\":\"OBJECT_ID_INCARNATION\",\"value\":\")[^\"]+", "$11:2000-01-01 00:00:00")
                + System.lineSeparator(), StandardOpenOption.APPEND);
        changeAndDrop(true);

        final AtomicReference<String> completion = new AtomicReference<>();
        assertThat(runAndCollect(config(true, false).build(), completion))
                .containsExactly("c:id=2 data=a2", "u:id=1 data=u1", "c:id=3 data=a3", "u:id=2 data=u2", "d:id=3 data=a3");
        assertThat(completion.get()).isNull();
    }

    private void replaceRecordedIncarnation(String replacement) throws IOException {
        final String recorded = ",\\{\"name\":\"OBJECT_ID_INCARNATION\",\"value\":\"[^\"]+\"\\}";
        final String history = java.nio.file.Files.readString(TestHelper.SCHEMA_HISTORY_PATH);
        assertThat(history).containsPattern(recorded);
        java.nio.file.Files.writeString(TestHelper.SCHEMA_HISTORY_PATH, history.replaceAll(recorded, replacement));
    }

    /** The rolled back insert must not be emitted, whether or not LogMiner reports its ROW_ID. */
    @Test
    @FixFor("debezium/dbz#3365")
    public void shouldNotEmitInsertRolledBackToSavepointOfDroppedTable() throws Exception {
        prepare(PLAIN_TABLE, true, false);
        changeAndPurge("BEGIN SAVEPOINT s; INSERT INTO dbz_cap (id, data) VALUES (2, 'rolled back'); ROLLBACK TO s; "
                + "INSERT INTO dbz_cap (id, data) VALUES (3, 'kept'); END;");
        final AtomicReference<String> completion = new AtomicReference<>();
        assertThat(runAndCollect(config(true, false).build(), completion)).containsExactly("c:id=3 data=kept");
        assertThat(completion.get()).isNull();
    }

    // ---- changes of the option and statements that the model does not follow -----------------------------------

    /** The history written without the recovery has no object id, the drop must not be moved in the history. */
    @Test
    @FixFor("debezium/dbz#3365")
    public void shouldCaptureTableCreatedAfterDropOfTableRecordedWithoutRecovery() throws Exception {
        final Configuration disabled = config(false, false).build();
        storeOffsetBeforeTableExists(disabled);
        connection.execute(PLAIN_TABLE);
        TestHelper.streamTable(connection, "dbz_cap");
        storeOffsetBeforeTableExists(disabled);
        assertTableCreatedAfterDeliveredDrop(config(true, false).build(), config(true, false).build());
    }

    @Test
    @FixFor("debezium/dbz#3365")
    public void shouldCaptureTableCreatedAfterRecoveryIsDisabled() throws Exception {
        prepare(PLAIN_TABLE, true, false);
        assertTableCreatedAfterDeliveredDrop(config(true, false).build(), config(false, false).build());
    }

    /** Drops the table while an older transaction is open, then creates one of another structure and restarts. */
    private void assertTableCreatedAfterDeliveredDrop(Configuration dropped, Configuration restarted) throws Exception {
        try (OracleConnection other = TestHelper.testConnection()) {
            openTransactionAndStoreOffsetAtItsStart(other, dropped);
            connection.execute("DROP TABLE dbz_cap PURGE");
            connection.execute("INSERT INTO dbz_keep VALUES (999, 'marker')");
            connection.execute("COMMIT");
            final AtomicReference<String> completion = new AtomicReference<>();
            runAndCollect(dropped, completion);
            assertThat(completion.get()).isNull();
            stopConnector();

            connection.execute(OTHER_STRUCTURE);
            TestHelper.streamTable(connection, "dbz_cap");
            connection.execute("INSERT INTO dbz_cap (id, name, amount) VALUES (20, 'other', 7)");
            connection.execute("INSERT INTO dbz_keep VALUES (998, 'marker')");
            connection.execute("COMMIT");
            final AtomicReference<String> restartCompletion = new AtomicReference<>();
            assertThat(runAndCollect(restarted, restartCompletion, 998)).containsExactly("c:id=20 name=other amount=7");
            assertThat(restartCompletion.get()).isNull();
            other.execute("COMMIT");
        }
    }

    @Test
    @FixFor("debezium/dbz#3365")
    public void shouldNotRecoverTableAlteredWhileRecoveryWasDisabled() throws Exception {
        prepare(WIDE_TABLE, true, false);
        final Configuration disabled = config(false, false).build();
        connection.execute("ALTER TABLE dbz_cap SET UNUSED (data)");
        connection.execute("ALTER TABLE dbz_cap ADD (extra varchar2(20))");
        storeOffsetBeforeTableExists(disabled);
        changeAndPurge("INSERT INTO dbz_cap (id, last) VALUES (2, 'L2')");
        assertChangesNotRecovered(config(true, false).build());
    }

    @Test
    @FixFor("debezium/dbz#3365")
    public void shouldNotRecoverTableWithSchemaQualifiedObjectType() throws Exception {
        final Configuration config = config(true, false).build();
        storeOffsetBeforeTableExists(config);
        connection.execute("CREATE TABLE dbz_cap (id numeric(9,0) primary key, loc MDSYS.SDO_GEOMETRY, name varchar2(20), "
                + "last varchar2(20))");
        TestHelper.streamTable(connection, "dbz_cap");
        changeAndPurge("INSERT INTO dbz_cap (id, name, last) VALUES (2, 'n2', 'L2')");
        assertChangesNotRecovered(config, UNSUPPORTED_TYPE);
    }

    /** The statement of an excluded user is not applied to the model, the row would fit it with shifted columns. */
    @Test
    @FixFor("debezium/dbz#3365")
    public void shouldNotRecoverTableAlteredByExcludedUser() throws Exception {
        prepare(WIDE_TABLE, true, false);
        final Configuration config = config(true, false)
                .with(OracleConnectorConfig.LOG_MINING_SCHEMA_CHANGES_USERNAME_EXCLUDE_LIST, "SYS,SYSTEM," + TestHelper.SCHEMA_USER.toUpperCase())
                .build();
        connection.execute("ALTER TABLE dbz_cap DROP COLUMN data");
        storeOffsetBeforeTableExists(config);
        changeAndPurge("INSERT INTO dbz_cap (id, mid, last) VALUES (2, 'm2', 'L2')");
        assertChangesNotRecovered(config);
    }

    /** Without the statement, the row would fit the model with shifted columns. */
    @Test
    @FixFor("debezium/dbz#3365")
    public void shouldNotRecoverTableAlteredFromPlSql() throws Exception {
        prepare(WIDE_TABLE, true, false);
        connection.execute("BEGIN EXECUTE IMMEDIATE 'ALTER TABLE dbz_cap DROP COLUMN data'; END;");
        changeAndPurge("INSERT INTO dbz_cap (id, mid, last) VALUES (2, 'm2', 'L2')");
        assertChangesNotRecovered(config(true, false).build());
    }

    /** A statement that fails to parse is not recorded as a schema change, the mark has to survive restarts. */
    @Test
    @FixFor("debezium/dbz#3365")
    public void shouldNotRecoverTableAfterUnparseableAlterAndRestart() throws Exception {
        prepare(PLAIN_TABLE, true, false);
        final Configuration config = config(true, false)
                .with(SchemaHistory.SKIP_UNPARSEABLE_DDL_STATEMENTS, true)
                .build();
        connection.execute("ALTER TABLE dbz_cap ADD (c numeric(9,0), v AS (id + 1))");
        storeOffsetBeforeTableExists(config);
        connection.execute("ALTER TABLE dbz_cap ADD (d numeric(9,0))");
        storeOffsetBeforeTableExists(config);
        changeAndPurge("INSERT INTO dbz_cap (id, data, c) VALUES (2, 'a2', 5)");
        assertChangesNotRecovered(config);
    }

    /** The offsets are those of the DROP TABLE, with its transaction and without a later commit. */
    @Test
    @FixFor("debezium/dbz#3365")
    public void shouldCaptureTableCreatedAfterDropThatWasTheLastEvent() throws Exception {
        prepare(PLAIN_TABLE, true, false);
        assertTableCreatedAfterDropAsLastEvent(config(true, false).build(), config(true, false).build());
    }

    @Test
    @FixFor("debezium/dbz#3365")
    public void shouldCaptureTableCreatedAfterDropThatWasTheLastEventAndRecoveryIsDisabled() throws Exception {
        prepare(PLAIN_TABLE, true, false);
        assertTableCreatedAfterDropAsLastEvent(config(true, false).build(), config(false, false).build());
    }

    private void assertTableCreatedAfterDropAsLastEvent(Configuration dropped, Configuration restarted) throws Exception {
        try (OracleConnection other = TestHelper.testConnection()) {
            openTransactionAndStoreOffsetAtItsStart(other, dropped);
            connection.execute("DROP TABLE dbz_cap PURGE");
            // neither a row nor a heartbeat follows, the schema change event of the drop stores the last offset
            start(OracleConnector.class, dropped.edit().with(RelationalDatabaseConnectorConfig.INCLUDE_SCHEMA_CHANGES, true).build());
            assertConnectorIsRunning();
            final List<SourceRecord> all = new ArrayList<>();
            Awaitility.await()
                    .atMost(Duration.ofSeconds(90))
                    .pollInSameThread()
                    .until(() -> {
                        consumeAvailableRecords(all::add);
                        return all.stream().anyMatch(this::isDropTableSchemaChange);
                    });
            stopConnector();

            // The restart is at the offsets of the drop itself, the buffered adapter has not recorded its commit in them
            final Struct drop = ((Struct) all.stream().filter(this::isDropTableSchemaChange).findFirst().get().value()).getStruct("source");
            final Map<String, Object> offset = readLastCommittedOffset(dropped,
                    new OraclePartition(TestHelper.SERVER_NAME, TestHelper.DATABASE).getSourcePartition());
            assertThat(offset.get(SourceInfo.TXID_KEY)).isEqualTo(drop.getString(SourceInfo.TXID_KEY));
            if (!TestHelper.isUnbufferedLogMiner()) {
                assertThat(CommitScn.valueOf((String) offset.get(SourceInfo.COMMIT_SCN_KEY)).getMaxCheckpointScn())
                        .isLessThan(Scn.valueOf(drop.getString(SourceInfo.SCN_KEY)));
            }

            connection.execute(OTHER_STRUCTURE);
            TestHelper.streamTable(connection, "dbz_cap");
            connection.execute("INSERT INTO dbz_cap (id, name, amount) VALUES (20, 'other', 7)");
            connection.execute("INSERT INTO dbz_keep VALUES (998, 'marker')");
            connection.execute("COMMIT");
            final AtomicReference<String> completion = new AtomicReference<>();
            assertThat(runAndCollect(restarted.edit().with(RelationalDatabaseConnectorConfig.INCLUDE_SCHEMA_CHANGES, false).build(),
                    completion, 998)).containsExactly("c:id=20 name=other amount=7");
            assertThat(completion.get()).isNull();
            other.execute("COMMIT");
        }
    }

    private boolean isDropTableSchemaChange(SourceRecord record) {
        return record.topic().equals(TestHelper.SERVER_NAME)
                && ((Struct) record.value()).getString("ddl").toUpperCase().startsWith("DROP TABLE");
    }
}
