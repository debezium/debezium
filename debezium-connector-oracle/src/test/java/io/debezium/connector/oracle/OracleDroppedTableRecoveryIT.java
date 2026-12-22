/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.ByteBuffer;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.kafka.connect.data.Field;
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
import io.debezium.connector.oracle.util.TestHelper;
import io.debezium.doc.FixFor;
import io.debezium.embedded.async.AbstractAsyncEngineConnectorTest;

/**
 * Tests of {@code log.mining.dropped.table.recovery}: changes of a captured table that was dropped (to the recycle
 * bin, or purged) before the connector mined its redo. The table is captured by an include list that names it, so
 * LogMiner's query filter would drop the changes of the dropped table, which LogMiner no longer names after the DROP
 * ({@code BIN$...} or {@code UNKNOWN.OBJ# <id>}), unless the option is enabled.
 * <ul>
 * <li>option disabled (default): the changes are lost, the connector keeps running (the behavior of the
 * 'online_catalog' strategy without the option),</li>
 * <li>option enabled: the changes are emitted, a LOB value that LogMiner cannot read stops the connector
 * according to {@code event.processing.failure.handling.mode}, it is never emitted silently without its content.</li>
 * </ul>
 */
@SkipWhenAdapterNameIsNot(value = SkipWhenAdapterNameIsNot.AdapterName.ANY_LOGMINER, reason = "Applies to LogMiner only")
@SkipWhenLogMiningStrategyIs(value = SkipWhenLogMiningStrategyIs.Strategy.HYBRID, reason = "Hybrid strategy always resolves dropped tables")
public class OracleDroppedTableRecoveryIT extends AbstractAsyncEngineConnectorTest {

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

    private Configuration.Builder config(boolean recovery, boolean lob, String failureMode) {
        Configuration.Builder b = config(recovery, lob);
        return failureMode == null ? b : b.with(OracleConnectorConfig.EVENT_PROCESSING_FAILURE_HANDLING_MODE, failureMode);
    }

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
        final StringBuilder sb = new StringBuilder(op).append(':');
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

        start(OracleConnector.class, config(recovery, lob).build());
        assertConnectorIsRunning();
        waitForStreamingRunning(TestHelper.CONNECTOR_NAME, TestHelper.SERVER_NAME);
        connection.execute("INSERT INTO dbz_cap (id, data) VALUES (1, 'init')");
        connection.execute("COMMIT");
        assertThat(consumeRecordsByTopic(1).recordsForTopic("server1.DEBEZIUM.DBZ_CAP")).hasSize(1);
        // move the stored offset past the captured insert
        connection.execute("INSERT INTO dbz_keep VALUES (100, 'advance')");
        connection.execute("COMMIT");
        consumeRecordsByTopic(1);
        Thread.sleep(10_000);
        stopConnector();
    }

    private List<String> runAndCollect(Configuration config, AtomicReference<String> completion) throws Exception {
        start(OracleConnector.class, config, (success, message, error) -> {
            completion.set(success ? "STOPPED ok" : "FAILED " + message + " " + (error == null ? "" : error.getMessage()));
        });
        final List<SourceRecord> all = new ArrayList<>();
        final long end = System.currentTimeMillis() + 90_000;
        while (System.currentTimeMillis() < end) {
            consumeAvailableRecords(all::add);
            final boolean marker = all.stream().anyMatch(r -> r.topic().endsWith("DBZ_KEEP") && fmt(r).contains("id=999"));
            if (marker || completion.get() != null) {
                break;
            }
            Thread.sleep(500);
        }
        Thread.sleep(2000);
        consumeAvailableRecords(all::add);
        final List<String> captured = new ArrayList<>();
        for (SourceRecord r : all) {
            if (r.topic().endsWith("DBZ_CAP")) {
                captured.add(fmt(r));
            }
        }
        return captured;
    }

    private void changeAndDrop(boolean purge) throws SQLException {
        connection.execute("INSERT INTO dbz_cap (id, data) VALUES (2, 'a2')");
        connection.execute("UPDATE dbz_cap SET data = 'u1' WHERE id = 1");
        connection.execute("INSERT INTO dbz_cap (id, data) VALUES (3, 'a3')");
        connection.execute("UPDATE dbz_cap SET data = 'u2' WHERE id = 2");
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
        assertThat(events).containsExactly("c:id=2 data=a2", "u:id=1 data=u1", "c:id=3 data=a3", "u:id=2 data=u2");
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
        assertThat(events).containsExactly("c:id=2 data=a2", "u:id=1 data=u1", "c:id=3 data=a3", "u:id=2 data=u2");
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

    /** A change of a table that is not captured, and that is dropped, is skipped also with the option enabled. */
    @Test
    @FixFor("debezium/dbz#3365")
    public void shouldSkipChangesOfDroppedTableThatIsNotCapturedWhenRecoveryIsEnabled() throws Exception {
        prepare(PLAIN_TABLE, true, false);
        connection.execute("CREATE TABLE dbz_other (id numeric(9,0) primary key, data varchar2(50))");
        TestHelper.streamTable(connection, "dbz_other");
        connection.execute("INSERT INTO dbz_other VALUES (1, 'x')");
        connection.execute("COMMIT");
        changeCapturedTable();
        connection.execute("DROP TABLE dbz_other PURGE");
        connection.execute("DROP TABLE dbz_cap PURGE");
        markerAndCollectAndAssert("c:id=2 data=a2", "u:id=1 data=u1", "c:id=3 data=a3");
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

    // ---- LOB content that LogMiner cannot read --------------------------------------------------------------------

    /**
     * Row 3 gets its LOB content through DBMS_LOB after the insert. For a table dropped before its redo is mined LogMiner
     * reports the LOB locator with the SQL_REDO "Dictionary Version Mismatch", which carries neither the row nor the column,
     * so the LOB value cannot be reconstructed.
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

    @Test
    @FixFor("debezium/dbz#3365")
    public void shouldStopWhenLobOfDroppedCapturedTableCannotBeRead() throws Exception {
        prepare(LOB_TABLE, true, true);
        changeWithLobAndDrop();
        final AtomicReference<String> completion = new AtomicReference<>();
        final List<String> events = runAndCollect(config(true, true).build(), completion);
        // default event.processing.failure.handling.mode=fail: the connector fails, no row without its LOB is emitted
        assertThat(completion.get()).startsWith("FAILED");
        // events of the same transaction that precede the unreadable LOB locator were already dispatched (the offset does
        // not move past the transaction, so they are delivered again after the restart), nothing follows the failing event
        assertThat(events).doesNotContain("u:id=2 data=u2 content=bytes[28]");
    }

    @Test
    @FixFor("debezium/dbz#3365")
    public void shouldEmitRowWithoutLobAndWarnWhenFailureModeIsWarn() throws Exception {
        prepare(LOB_TABLE, true, true);
        changeWithLobAndDrop();
        final AtomicReference<String> completion = new AtomicReference<>();
        final List<String> events = runAndCollect(config(true, true, "warn").build(), completion);
        assertThat(completion.get()).isNull();
        assertThat(events).hasSize(4);
        // the LOB of row 3 is missing (empty), which the user chose by setting the mode to warn
        assertThat(events).anyMatch(e -> e.startsWith("c:id=3") && e.contains("content=bytes[0]"));
    }

    @Test
    @FixFor("debezium/dbz#3365")
    public void shouldEmitRowWithoutLobWhenFailureModeIsSkip() throws Exception {
        prepare(LOB_TABLE, true, true);
        changeWithLobAndDrop();
        final AtomicReference<String> completion = new AtomicReference<>();
        final List<String> events = runAndCollect(config(true, true, "skip").build(), completion);
        assertThat(completion.get()).isNull();
        assertThat(events).hasSize(4);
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
}
