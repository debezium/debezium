/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.sqlserver;

import static org.assertj.core.api.Assertions.fail;

import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.assertj.core.api.SoftAssertions;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.debezium.config.CommonConnectorConfig;
import io.debezium.config.Configuration;
import io.debezium.connector.common.BaseSourceTask;
import io.debezium.connector.sqlserver.SqlServerConnectorConfig.SnapshotMode;
import io.debezium.connector.sqlserver.util.TestHelper;
import io.debezium.data.Envelope;
import io.debezium.doc.FixFor;
import io.debezium.embedded.async.AbstractAsyncEngineConnectorTest;
import io.debezium.jdbc.JdbcConnection;
import io.debezium.junit.logging.LogInterceptor;
import io.debezium.relational.history.SchemaHistory;
import io.debezium.util.Testing;

/**
 * Integration tests for a table whose column names differ only by case ({@code Id}/{@code id}, {@code Code}/{@code code},
 * {@code Note}/{@code note}), in a database with a case-sensitive collation. Every event must carry both columns of each
 * pair, each with its own value.
 */
public class SqlServerCaseOnlyColumnNamesIT extends AbstractAsyncEngineConnectorTest {

    private static final String COLLATION = "Latin1_General_CS_AS";
    private static final String TOPIC = "server1.testDB1.dbo.pair";
    private static final String SWAP_TOPIC = "server1.testDB1.dbo.swp";
    private static final String PK_TOPIC = "server1.testDB1.dbo.pkpair";

    private SqlServerConnection connection;
    private SoftAssertions soft;

    @BeforeEach
    void before() throws SQLException, InterruptedException {
        soft = new SoftAssertions();
        TestHelper.createTestDatabase(TestHelper.TEST_DATABASE_1, COLLATION);
        connection = TestHelper.testConnection();
        connection.execute(
                "CREATE TABLE pair (pair_id int PRIMARY KEY, Id int NOT NULL, id int NOT NULL, Code varchar(10) NOT NULL, code varchar(10) NULL, Note varchar(10) NULL)",
                "CREATE TABLE debezium_signal (id varchar(64), type varchar(32), data varchar(2048))");
        TestHelper.enableTableCdc(connection, "pair");
        TestHelper.enableTableCdc(connection, "debezium_signal");
        TestHelper.adjustCdcPollingInterval(connection, 1);

        initializeConnectorTestFramework();
        Testing.Files.delete(TestHelper.SCHEMA_HISTORY_PATH);
        Thread.sleep(Duration.ofSeconds(TestHelper.waitTimeForLsnTimeMapping()).toMillis());
    }

    @AfterEach
    void after() throws SQLException {
        stopConnector();
        if (connection != null) {
            connection.close();
        }
        try (SqlServerConnection admin = TestHelper.adminConnection()) {
            admin.connect();
            TestHelper.dropTestDatabase(admin, TestHelper.TEST_DATABASE_2);
        }
    }

    private Configuration.Builder config(SnapshotMode mode) {
        return TestHelper.defaultConfig()
                .with(SqlServerConnectorConfig.SNAPSHOT_MODE, mode)
                .with(SqlServerConnectorConfig.TABLE_INCLUDE_LIST, "dbo.pair,dbo.swp,dbo.pkpair,dbo.debezium_signal")
                .with(SqlServerConnectorConfig.SIGNAL_DATA_COLLECTION, "testDB1.dbo.debezium_signal");
    }

    /** Insert statement for row n; every column of every row carries a distinct value. */
    private static String insert(int n) {
        return String.format("INSERT INTO pair (pair_id, Id, id, Code, code, Note) VALUES (%d, %d, %d, 'UP%d', 'lo%d', 'N%d')",
                n, 100 * n + 1, 100 * n + 2, n, n, n);
    }

    private static String insertWithLowerNote(int n) {
        return String.format("INSERT INTO pair (pair_id, Id, id, Code, code, Note, note) VALUES (%d, %d, %d, 'UP%d', 'lo%d', 'N%d', 'n%d')",
                n, 100 * n + 1, 100 * n + 2, n, n, n, n);
    }

    /** Inserts rows 1..count and waits until the CDC capture job has written the last one to the change table. */
    private void preload(int count) throws SQLException {
        for (int n = 1; n <= count; n++) {
            connection.execute(insert(n));
        }
        final int last = count;
        TestHelper.waitForCdcRecord(connection, "pair", rs -> rs.getInt("pair_id") == last);
    }

    private static Map<String, Object> expected(int n, boolean withLowerNote) {
        final Map<String, Object> row = new LinkedHashMap<>();
        row.put("pair_id", n);
        row.put("Id", 100 * n + 1);
        row.put("id", 100 * n + 2);
        row.put("Code", "UP" + n);
        row.put("code", "lo" + n);
        row.put("Note", "N" + n);
        if (withLowerNote) {
            row.put("note", "n" + n);
        }
        return row;
    }

    private static Map<String, Object> actual(Struct struct) {
        final Map<String, Object> map = new LinkedHashMap<>();
        for (Field field : struct.schema().fields()) {
            map.put(field.name(), struct.get(field));
        }
        return map;
    }

    private static String dump(SourceRecord record) {
        final StringBuilder sb = new StringBuilder();
        sb.append("topic=").append(record.topic());
        sb.append(" key=").append(record.key() instanceof Struct k ? actual(k) : record.key());
        if (record.value() instanceof Struct v) {
            if (v.schema().field(Envelope.FieldName.OPERATION) != null) {
                sb.append(" op=").append(v.get(Envelope.FieldName.OPERATION));
                sb.append(" before=").append(v.getStruct(Envelope.FieldName.BEFORE) == null ? null : actual(v.getStruct(Envelope.FieldName.BEFORE)));
                sb.append(" after=").append(v.getStruct(Envelope.FieldName.AFTER) == null ? null : actual(v.getStruct(Envelope.FieldName.AFTER)));
            }
            else {
                sb.append(" value=").append(actual(v));
            }
        }
        else {
            sb.append(" value=").append(record.value());
        }
        return sb.toString();
    }

    /** Consumes {@code total} records of any topic, and returns those of the pair topic. */
    private List<SourceRecord> consume(int total) throws InterruptedException {
        return consume(total, TOPIC);
    }

    /** Consumes {@code total} records of any topic, and returns those of the given topic. */
    private List<SourceRecord> consume(int total, String topic) throws InterruptedException {
        final List<SourceRecord> result = new ArrayList<>();
        final List<SourceRecord> records = consumeRecordsByTopic(total).recordsForTopic(topic);
        if (records != null) {
            result.addAll(records);
        }
        return result;
    }

    private static Map<String, Object> row(Object... namesAndValues) {
        final Map<String, Object> row = new LinkedHashMap<>();
        for (int i = 0; i < namesAndValues.length; i += 2) {
            row.put((String) namesAndValues[i], namesAndValues[i + 1]);
        }
        return row;
    }

    private Map<String, Object> after(SourceRecord record) {
        return actual(((Struct) record.value()).getStruct(Envelope.FieldName.AFTER));
    }

    private SourceRecord single(int count, int index) throws InterruptedException {
        final List<SourceRecord> records = consume(count);
        if (records.size() <= index) {
            fail("Expected at least " + (index + 1) + " records for " + TOPIC + " but got " + records.size());
        }
        return records.get(index);
    }

    private void assertKey(SourceRecord record, int n) {
        soft.assertThat(actual((Struct) record.key())).as("key: " + dump(record)).isEqualTo(Map.of("pair_id", n));
    }

    private void assertAfter(SourceRecord record, int n, boolean withLowerNote, String op) {
        final Struct value = (Struct) record.value();
        soft.assertThat(value.get(Envelope.FieldName.OPERATION)).as(dump(record)).isEqualTo(op);
        soft.assertThat(actual(value.getStruct(Envelope.FieldName.AFTER))).as("after: " + dump(record)).isEqualTo(expected(n, withLowerNote));
    }

    @Test
    @FixFor("debezium/dbz#3333")
    void shouldCaptureBothColumnsOfEachPairInInitialSnapshot() throws Exception {
        preload(2);
        start(SqlServerConnector.class, config(SnapshotMode.INITIAL).build());
        assertConnectorIsRunning();

        final List<SourceRecord> records = consume(2);
        soft.assertThat(records).as("snapshot records").hasSize(2);
        for (int i = 0; i < Math.min(2, records.size()); i++) {
            assertKey(records.get(i), i + 1);
            assertAfter(records.get(i), i + 1, false, "r");
        }
        soft.assertAll();
    }

    @Test
    @FixFor("debezium/dbz#3333")
    void shouldStreamBothColumnsOfEachPair() throws Exception {
        start(SqlServerConnector.class, config(SnapshotMode.NO_DATA).build());
        assertConnectorIsRunning();
        TestHelper.waitForStreamingStarted();

        connection.execute(insert(1));
        SourceRecord insert = single(1, 0);
        assertKey(insert, 1);
        assertAfter(insert, 1, false, "c");

        connection.execute("UPDATE pair SET Id = 901, id = 902, Code = 'UPX', code = 'lox', Note = 'NX' WHERE pair_id = 1");
        final SourceRecord update = single(1, 0);
        assertKey(update, 1);
        final Struct updateValue = (Struct) update.value();
        soft.assertThat(updateValue.get(Envelope.FieldName.OPERATION)).as(dump(update)).isEqualTo("u");
        soft.assertThat(actual(updateValue.getStruct(Envelope.FieldName.BEFORE))).as("update before: " + dump(update)).isEqualTo(expected(1, false));
        final Map<String, Object> updated = new LinkedHashMap<>();
        updated.put("pair_id", 1);
        updated.put("Id", 901);
        updated.put("id", 902);
        updated.put("Code", "UPX");
        updated.put("code", "lox");
        updated.put("Note", "NX");
        soft.assertThat(actual(updateValue.getStruct(Envelope.FieldName.AFTER))).as("update after: " + dump(update)).isEqualTo(updated);

        connection.execute("DELETE FROM pair WHERE pair_id = 1");
        final List<SourceRecord> delete = consume(2);
        soft.assertThat(delete).as("delete + tombstone").hasSize(2);
        if (delete.isEmpty()) {
            soft.assertAll();
            return;
        }
        assertKey(delete.get(0), 1);
        final Struct deleteValue = (Struct) delete.get(0).value();
        soft.assertThat(deleteValue.get(Envelope.FieldName.OPERATION)).as(dump(delete.get(0))).isEqualTo("d");
        soft.assertThat(actual(deleteValue.getStruct(Envelope.FieldName.BEFORE))).as("delete before: " + dump(delete.get(0))).isEqualTo(updated);
        soft.assertAll();
    }

    @Test
    @FixFor("debezium/dbz#3333")
    void shouldCaptureNewPairMemberAfterSchemaChange() throws Exception {
        start(SqlServerConnector.class, config(SnapshotMode.NO_DATA).build());
        assertConnectorIsRunning();
        TestHelper.waitForStreamingStarted();

        connection.execute(insert(1));
        final SourceRecord before = single(1, 0);
        assertAfter(before, 1, false, "c");

        // Add a column pairing by case with the existing Note, and create a second capture instance.
        connection.execute("ALTER TABLE pair ADD note varchar(10) NULL");
        TestHelper.enableTableCdc(connection, "pair", "pair_v2");
        TestHelper.waitForMaxLsnPastChangeTablesStartLsn(connection);

        connection.execute(insertWithLowerNote(2));
        connection.execute(insertWithLowerNote(3));
        final List<SourceRecord> after = consume(2);
        soft.assertThat(after).as("records after schema change").hasSize(2);
        for (int i = 0; i < Math.min(2, after.size()); i++) {
            assertKey(after.get(i), i + 2);
            assertAfter(after.get(i), i + 2, true, "c");
        }
        soft.assertAll();
    }

    @Test
    @FixFor("debezium/dbz#3333")
    void shouldKeepPairsAfterRestartFromSchemaHistory() throws Exception {
        preload(1);
        final Configuration config = config(SnapshotMode.INITIAL).build();
        start(SqlServerConnector.class, config);
        assertConnectorIsRunning();
        final SourceRecord snapshot = single(1, 0);
        assertAfter(snapshot, 1, false, "r");
        TestHelper.waitForStreamingStarted();

        stopConnector();
        connection.execute(insert(2));

        start(SqlServerConnector.class, config);
        assertConnectorIsRunning();
        final SourceRecord restarted = single(1, 0);
        assertKey(restarted, 2);
        assertAfter(restarted, 2, false, "c");
        soft.assertAll();
    }

    @Test
    @FixFor("debezium/dbz#3333")
    void shouldCaptureBothColumnsOfEachPairInIncrementalSnapshot() throws Exception {
        preload(3);
        start(SqlServerConnector.class, config(SnapshotMode.INITIAL).build());
        assertConnectorIsRunning();
        TestHelper.waitForStreamingStarted();

        // Drain the initial snapshot (op=r), so that only incremental snapshot reads remain afterwards.
        final List<SourceRecord> initial = consume(3);
        soft.assertThat(initial).as("initial snapshot records (drained)").hasSize(3);

        connection.execute("INSERT INTO debezium_signal VALUES ('signal-1', 'execute-snapshot', "
                + "'{\"data-collections\": [\"testDB1.dbo.pair\"]}')");

        // The signal table emits the signal row and the two window watermarks (3 records) next to the 3 snapshot reads.
        final List<SourceRecord> records = consume(6);
        soft.assertThat(records).as("incremental snapshot records").hasSize(3);
        for (int i = 0; i < Math.min(3, records.size()); i++) {
            assertKey(records.get(i), i + 1);
            assertAfter(records.get(i), i + 1, false, "r");
        }
        soft.assertAll();
    }

    @Test
    @FixFor("debezium/dbz#3333")
    void shouldKeepPairValuesAfterOneMemberIsDroppedAndAddedAgain() throws Exception {
        connection.execute("CREATE TABLE swp (pk int PRIMARY KEY, Val int NULL, val int NULL)");
        TestHelper.enableTableCdc(connection, "swp");
        start(SqlServerConnector.class, config(SnapshotMode.NO_DATA).build());
        assertConnectorIsRunning();
        TestHelper.waitForStreamingStarted();

        connection.execute("INSERT INTO swp (pk, Val, val) VALUES (1, 11, 12)");
        final List<SourceRecord> first = consume(1, SWAP_TOPIC);
        soft.assertThat(first).hasSize(1);
        if (!first.isEmpty()) {
            soft.assertThat(after(first.get(0))).as(dump(first.get(0))).isEqualTo(row("pk", 1, "Val", 11, "val", 12));
        }

        // Val moves after val; both columns keep their type, so only the case of the names tells the two tables apart
        connection.execute("ALTER TABLE swp DROP COLUMN Val", "ALTER TABLE swp ADD Val int NULL");
        TestHelper.enableTableCdc(connection, "swp", "swp_v2");
        TestHelper.waitForMaxLsnPastChangeTablesStartLsn(connection);

        connection.execute("INSERT INTO swp (pk, Val, val) VALUES (2, 21, 22)");
        final List<SourceRecord> second = consume(1, SWAP_TOPIC);
        soft.assertThat(second).hasSize(1);
        if (!second.isEmpty()) {
            soft.assertThat(after(second.get(0))).as(dump(second.get(0))).isEqualTo(row("pk", 2, "val", 22, "Val", 21));
        }
        soft.assertAll();
    }

    @Test
    @FixFor("debezium/dbz#3333")
    void shouldUseNewNameAfterColumnIsReplacedByOneDifferingOnlyByCase() throws Exception {
        start(SqlServerConnector.class, config(SnapshotMode.NO_DATA).build());
        assertConnectorIsRunning();
        TestHelper.waitForStreamingStarted();

        connection.execute(insert(1));
        assertAfter(single(1, 0), 1, false, "c");

        connection.execute("ALTER TABLE pair DROP COLUMN Note", "ALTER TABLE pair ADD note varchar(10) NULL");
        TestHelper.enableTableCdc(connection, "pair", "pair_v2");
        TestHelper.waitForMaxLsnPastChangeTablesStartLsn(connection);

        connection.execute("INSERT INTO pair (pair_id, Id, id, Code, code, note) VALUES (2, 201, 202, 'UP2', 'lo2', 'n2')");
        final SourceRecord record = single(1, 0);
        soft.assertThat(after(record)).as(dump(record)).isEqualTo(row("pair_id", 2, "Id", 201, "id", 202, "Code", "UP2", "code", "lo2", "note", "n2"));
        soft.assertAll();
    }

    @Test
    @FixFor("debezium/dbz#3333")
    void shouldCapturePairInPrimaryKey() throws Exception {
        connection.execute("CREATE TABLE pkpair (Id int NOT NULL, id int NOT NULL, v varchar(10) NULL, PRIMARY KEY (Id, id))");
        TestHelper.enableTableCdc(connection, "pkpair");
        // (1, 2) and (2, 1) differ only in which member of the pair holds which value
        connection.execute("INSERT INTO pkpair VALUES (1, 2, 'a')", "INSERT INTO pkpair VALUES (2, 1, 'b')", "INSERT INTO pkpair VALUES (3, 3, 'c')");
        TestHelper.waitForCdcRecord(connection, "pkpair", rs -> rs.getString("v").equals("c"));

        start(SqlServerConnector.class, config(SnapshotMode.INITIAL).build());
        assertConnectorIsRunning();
        final List<SourceRecord> snapshot = consume(3, PK_TOPIC);
        soft.assertThat(snapshot).as("snapshot records").hasSize(3);
        assertPkPairRecords(snapshot);
        TestHelper.waitForStreamingStarted();

        connection.execute("INSERT INTO pkpair VALUES (4, 5, 'd')");
        final List<SourceRecord> streamed = consume(1, PK_TOPIC);
        soft.assertThat(streamed).hasSize(1);
        if (!streamed.isEmpty()) {
            soft.assertThat(actual((Struct) streamed.get(0).key())).as(dump(streamed.get(0))).isEqualTo(row("Id", 4, "id", 5));
            soft.assertThat(after(streamed.get(0))).as(dump(streamed.get(0))).isEqualTo(row("Id", 4, "id", 5, "v", "d"));
        }

        // the incremental snapshot reads the table in chunks ordered by the primary key (Id, id)
        connection.execute("INSERT INTO debezium_signal VALUES ('signal-pk', 'execute-snapshot', "
                + "'{\"data-collections\": [\"testDB1.dbo.pkpair\"]}')");
        final List<SourceRecord> incremental = consume(7, PK_TOPIC);
        soft.assertThat(incremental).as("incremental snapshot records").hasSize(4);
        assertPkPairRecords(incremental);
        soft.assertAll();
    }

    private void assertPkPairRecords(List<SourceRecord> records) {
        final Map<Object, Object> rows = new LinkedHashMap<>();
        for (SourceRecord record : records) {
            soft.assertThat(after(record)).as(dump(record)).containsKeys("Id", "id", "v");
            soft.assertThat(actual((Struct) record.key())).as(dump(record))
                    .isEqualTo(row("Id", after(record).get("Id"), "id", after(record).get("id")));
            rows.put(after(record).get("v"), List.of(after(record).get("Id"), after(record).get("id")));
        }
        soft.assertThat(rows).as("rows by v").containsEntry("a", List.of(1, 2)).containsEntry("b", List.of(2, 1)).containsEntry("c", List.of(3, 3));
    }

    @Test
    @FixFor("debezium/dbz#3333")
    void shouldCaptureBothColumnsOfEachPairWithMemoryOptimization() throws Exception {
        preload(1);
        start(SqlServerConnector.class, config(SnapshotMode.INITIAL).with(SchemaHistory.MEMORY_OPTIMIZATION, "on").build());
        assertConnectorIsRunning();
        assertAfter(single(1, 0), 1, false, "r");
        TestHelper.waitForStreamingStarted();

        connection.execute(insert(2));
        assertAfter(single(1, 0), 2, false, "c");
        soft.assertAll();
    }

    @Test
    @FixFor("debezium/dbz#3333")
    void shouldChooseColumnModeByCollationOfEachDatabase() throws Exception {
        // testDB1 is case-sensitive (see before()); testDB2 gets the case-insensitive default collation of the server
        TestHelper.createTestDatabase(TestHelper.TEST_DATABASE_2);
        try (SqlServerConnection db2 = TestHelper.testConnection(TestHelper.TEST_DATABASE_2)) {
            db2.execute("CREATE TABLE ci_t (Id int PRIMARY KEY, Name varchar(20))", "INSERT INTO ci_t VALUES (1, 'one')");
            TestHelper.enableTableCdc(db2, "ci_t");
        }
        preload(1);

        soft.assertThat(connection.isCaseSensitiveDatabase(TestHelper.TEST_DATABASE_1)).as("testDB1 is case-sensitive").isTrue();
        soft.assertThat(connection.isCaseSensitiveDatabase(TestHelper.TEST_DATABASE_2)).as("testDB2 is case-sensitive").isFalse();

        final LogInterceptor logInterceptor = new LogInterceptor(JdbcConnection.class);
        start(SqlServerConnector.class, TestHelper.defaultConfig(TestHelper.TEST_DATABASE_1, TestHelper.TEST_DATABASE_2)
                .with(SqlServerConnectorConfig.SNAPSHOT_MODE, SnapshotMode.INITIAL)
                .with(SqlServerConnectorConfig.TABLE_INCLUDE_LIST, "dbo.pair,dbo.ci_t")
                .build());
        assertConnectorIsRunning();

        final SourceRecords records = consumeRecordsByTopic(2);
        final List<SourceRecord> pair = records.recordsForTopic(TOPIC);
        soft.assertThat(pair).as("testDB1 snapshot records").hasSize(1);
        if (!pair.isEmpty()) {
            assertKey(pair.get(0), 1);
            assertAfter(pair.get(0), 1, false, "r");
        }
        final List<SourceRecord> ci = records.recordsForTopic(TestHelper.topicName(TestHelper.TEST_DATABASE_2, "ci_t"));
        soft.assertThat(ci).as("testDB2 snapshot records").hasSize(1);
        if (!ci.isEmpty()) {
            soft.assertThat(after(ci.get(0))).as(dump(ci.get(0))).isEqualTo(row("Id", 1, "Name", "one"));
        }
        soft.assertThat(logInterceptor.containsWarnMessage("differ only by case")).isFalse();
        soft.assertAll();
    }

    @Test
    @FixFor("debezium/dbz#3333")
    void shouldRestartTaskWhenCollationOfOneDatabaseCannotBeRead() throws Exception {
        TestHelper.createTestDatabase(TestHelper.TEST_DATABASE_2);
        try (SqlServerConnection db2 = TestHelper.testConnection(TestHelper.TEST_DATABASE_2)) {
            db2.execute("CREATE TABLE ci_t (Id int PRIMARY KEY)");
            TestHelper.enableTableCdc(db2, "ci_t");
        }
        final LogInterceptor taskLog = new LogInterceptor(SqlServerConnectorTask.class);
        final LogInterceptor restartLog = new LogInterceptor(BaseSourceTask.class);
        // The connector validation opens every database, so testDB2 goes offline only after the connector has started
        start(SqlServerConnector.class, TestHelper.defaultConfig(TestHelper.TEST_DATABASE_1, TestHelper.TEST_DATABASE_2)
                .with(SqlServerConnectorConfig.SNAPSHOT_MODE, SnapshotMode.INITIAL)
                .with(SqlServerConnectorConfig.TABLE_INCLUDE_LIST, "dbo.pair,dbo.ci_t")
                .with(CommonConnectorConfig.RETRIABLE_RESTART_WAIT, 1000)
                .build());
        assertConnectorIsRunning();
        TestHelper.waitForStreamingStarted();

        setDatabase2State("OFFLINE WITH ROLLBACK IMMEDIATE");
        try {
            // Streaming fails on testDB2 and the task restarts. The restarted task cannot read the collation of testDB2, and
            // starts anyway, as it does without the collation check; it fails again when it reaches testDB2.
            Awaitility.await().atMost(Duration.ofSeconds(TestHelper.waitTimeForRecords() * 6L))
                    .until(() -> restartLog.containsMessage("Successfully restarted task"));
            soft.assertThat(taskLog.containsWarnMessage("Could not read the collation of database '" + TestHelper.TEST_DATABASE_2 + "'"))
                    .as("warning for testDB2").isTrue();
        }
        finally {
            try {
                stopConnector();
            }
            finally {
                // The database must be online again, otherwise it cannot be dropped and created again by later tests
                try {
                    setDatabase2State("ONLINE");
                }
                catch (SQLException e) {
                    Testing.print("Exception while setting database online " + e.getMessage());
                }
                Awaitility.await().atMost(Duration.ofSeconds(120)).pollInterval(Duration.ofSeconds(1)).until(() -> {
                    try (SqlServerConnection admin = TestHelper.adminConnection()) {
                        admin.connect();
                        return admin.queryAndMap("SELECT state_desc FROM sys.databases WHERE name = '" + TestHelper.TEST_DATABASE_2 + "'",
                                rs -> rs.next() && "ONLINE".equals(rs.getString(1)));
                    }
                });
            }
        }
        soft.assertAll();
    }

    // ALTER DATABASE cannot run inside a transaction, so it uses a new connection
    private static void setDatabase2State(String state) throws SQLException {
        try (SqlServerConnection admin = TestHelper.adminConnection()) {
            admin.connect();
            admin.execute("ALTER DATABASE " + TestHelper.TEST_DATABASE_2 + " SET " + state);
        }
    }
}
