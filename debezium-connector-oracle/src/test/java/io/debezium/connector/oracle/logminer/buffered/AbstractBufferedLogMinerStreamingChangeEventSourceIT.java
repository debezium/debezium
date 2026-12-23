/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.buffered;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;

import io.debezium.config.Configuration;
import io.debezium.connector.oracle.OracleConnection;
import io.debezium.connector.oracle.OracleConnector;
import io.debezium.connector.oracle.OracleConnectorConfig;
import io.debezium.connector.oracle.Scn;
import io.debezium.connector.oracle.SourceInfo;
import io.debezium.connector.oracle.junit.SkipOnDatabaseParameter;
import io.debezium.connector.oracle.util.OracleMetricsHelper;
import io.debezium.connector.oracle.util.TestHelper;
import io.debezium.data.Envelope;
import io.debezium.doc.FixFor;
import io.debezium.embedded.async.AbstractAsyncEngineConnectorTest;
import io.debezium.junit.logging.LogInterceptor;
import io.debezium.util.Testing;

/**
 * An abstract class for integration tests for {@link BufferedLogMinerStreamingChangeEventSource}.
 *
 * @author Chris Cranford
 */
public abstract class AbstractBufferedLogMinerStreamingChangeEventSourceIT extends AbstractAsyncEngineConnectorTest {

    private static final String WITHOUT_INTERNAL_EVENTS = "INTERNAL events are always mined, and this test asserts the known limitations "
            + "of the diagnostic mode without them, which also fails intermittently when Oracle runs a statement again (debezium/dbz#2634)";

    private OracleConnection connection;

    @BeforeEach
    void before() throws Exception {
        connection = TestHelper.testConnection();
        setConsumeTimeout(TestHelper.defaultMessageConsumerPollTimeout(), TimeUnit.SECONDS);
        initializeConnectorTestFramework();
        Testing.Files.delete(TestHelper.SCHEMA_HISTORY_PATH);

        TestHelper.dropTable(connection, "dbz3752");

        connection.execute("CREATE TABLE dbz3752(id number(9,0) primary key, name varchar2(50))");
        TestHelper.streamTable(connection, "dbz3752");
    }

    @AfterEach
    void after() throws Exception {
        stopConnector();
        if (connection != null) {
            TestHelper.dropTable(connection, "dbz3752");

            if (connection.getOracleVersion().getMajor() == 21) {
                // There are a number of Oracle RU for Oracle 21 that address shared memory fragmentation.
                // These are not applied to our CI Oracle 21 image, so this leads to allocation failures,
                // particularly with the XMLTYPE tests in this class. This is a workaround, to clear the
                // shared memory pool per test.
                TestHelper.flushSharedMemoryPool();
            }

            connection.close();
        }
    }

    protected abstract Configuration.Builder getBufferImplementationConfig();

    protected boolean hasPersistedState() {
        return false;
    }

    @Test
    @FixFor("DBZ-3752")
    public void shouldResumeFromPersistedState() throws Exception {
        if (!hasPersistedState()) {
            return;
        }

        // Start the connector using the specified buffer & not to drop the buffer across restarts.
        // The testing framework automatically specifies this as true so we need to override it.
        Configuration config = getBufferImplementationConfig()
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_DROP_ON_STOP, false)
                .with(OracleConnectorConfig.TABLE_INCLUDE_LIST, "DEBEZIUM\\.DBZ3752")
                .build();

        // Start connector and wait for streaming to begin
        start(OracleConnector.class, config);
        assertConnectorIsRunning();
        waitForStreamingRunning(TestHelper.CONNECTOR_NAME, TestHelper.SERVER_NAME);

        connection.execute("INSERT INTO dbz3752 (id,name) values (1, 'Mickey Mouse')");

        SourceRecords records = consumeRecordsByTopic(1);
        assertThat(records.allRecordsInOrder()).hasSize(1);

        List<SourceRecord> tableRecords = records.recordsForTopic("server1.DEBEZIUM.DBZ3752");
        assertThat(tableRecords).hasSize(1);

        Struct after = ((Struct) tableRecords.get(0).value()).getStruct(Envelope.FieldName.AFTER);
        assertThat(after.get("ID")).isEqualTo(1);
        assertThat(after.get("NAME")).isEqualTo("Mickey Mouse");

        // Stop the connector
        stopConnector();

        connection.execute("INSERT INTO dbz3752 (id,name) values (2, 'Donald Duck')");

        // Restart the connector
        // Upon restart it should rehydrate and begin processing from where it left off.
        start(OracleConnector.class, config);
        assertConnectorIsRunning();
        waitForStreamingRunning(TestHelper.CONNECTOR_NAME, TestHelper.SERVER_NAME);

        connection.execute("INSERT INTO dbz3752 (id,name) values (3, 'Roger Rabbit')");

        records = consumeRecordsByTopic(2);
        assertThat(records.allRecordsInOrder()).hasSize(2);

        tableRecords = records.recordsForTopic("server1.DEBEZIUM.DBZ3752");
        assertThat(tableRecords).hasSize(2);

        after = ((Struct) tableRecords.get(0).value()).getStruct(Envelope.FieldName.AFTER);
        assertThat(after.get("ID")).isEqualTo(2);
        assertThat(after.get("NAME")).isEqualTo("Donald Duck");

        after = ((Struct) tableRecords.get(1).value()).getStruct(Envelope.FieldName.AFTER);
        assertThat(after.get("ID")).isEqualTo(3);
        assertThat(after.get("NAME")).isEqualTo("Roger Rabbit");
    }

    @Test
    @FixFor("DBZ-3752")
    public void shouldResumeLongRunningTransactionFromPersistedState() throws Exception {
        if (!hasPersistedState()) {
            return;
        }

        // Start the connector using the specified buffer & not to drop the buffer across restarts.
        // The testing framework automatically specifies this as true so we need to override it.
        Configuration config = getBufferImplementationConfig()
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_DROP_ON_STOP, false)
                .with(OracleConnectorConfig.TABLE_INCLUDE_LIST, "DEBEZIUM\\.DBZ3752")
                .build();

        // Start connector and wait for streaming to begin
        start(OracleConnector.class, config);
        assertConnectorIsRunning();
        waitForStreamingRunning(TestHelper.CONNECTOR_NAME, TestHelper.SERVER_NAME);

        // Insert two records in two connection, one with a commit and one without.
        try (OracleConnection secondary = TestHelper.testConnection()) {
            connection.executeWithoutCommitting("INSERT INTO dbz3752 (id,name) values (1, 'Mickey Mouse')");
            secondary.execute("INSERT INTO dbz3752 (id,name) values (2, 'Donald Duck')");
        }

        // Get only record
        SourceRecords records = consumeRecordsByTopic(1);
        assertThat(records.allRecordsInOrder()).hasSize(1);
        List<SourceRecord> tableRecords = records.recordsForTopic("server1.DEBEZIUM.DBZ3752");
        assertThat(tableRecords).hasSize(1);

        // Assert record state
        Struct after = ((Struct) tableRecords.get(0).value()).getStruct(Envelope.FieldName.AFTER);
        assertThat(after.get("ID")).isEqualTo(2);
        assertThat(after.get("NAME")).isEqualTo("Donald Duck");

        // There should be no more records to consume.
        // The persisted state should contain the Mickey Mouse insert
        assertNoRecordsToConsume();

        // Shutdown the connector
        stopConnector();

        // todo: Verify that (id,name) of (1, 'Mickey Mouse') exists in the persisted data store

        // Add another record while connector off-line
        connection.executeWithoutCommitting("INSERT INTO dbz3752 (id,name) values (3, 'Minnie Mouse')");

        // Restart the connector
        start(OracleConnector.class, config);
        assertConnectorIsRunning();
        waitForStreamingRunning(TestHelper.CONNECTOR_NAME, TestHelper.SERVER_NAME);

        // Add last record after restarting
        connection.execute("INSERT INTO dbz3752 (id,name) values (4, 'Roger Rabbit')");

        // Get records
        records = consumeRecordsByTopic(3);
        assertThat(records.allRecordsInOrder()).hasSize(3);
        tableRecords = records.recordsForTopic("server1.DEBEZIUM.DBZ3752");
        assertThat(tableRecords).hasSize(3);

        after = ((Struct) tableRecords.get(0).value()).getStruct(Envelope.FieldName.AFTER);
        assertThat(after.get("ID")).isEqualTo(1);
        assertThat(after.get("NAME")).isEqualTo("Mickey Mouse");

        after = ((Struct) tableRecords.get(1).value()).getStruct(Envelope.FieldName.AFTER);
        assertThat(after.get("ID")).isEqualTo(3);
        assertThat(after.get("NAME")).isEqualTo("Minnie Mouse");

        after = ((Struct) tableRecords.get(2).value()).getStruct(Envelope.FieldName.AFTER);
        assertThat(after.get("ID")).isEqualTo(4);
        assertThat(after.get("NAME")).isEqualTo("Roger Rabbit");
    }

    @Test
    @FixFor("DBZ-8044")
    public void shouldLogAdditionalDetailsForAbandonedTransaction() throws Exception {
        TestHelper.dropTable(connection, "dbz8044");
        try {
            connection.execute("CREATE TABLE dbz8044 (id numeric(9,0) primary key, data varchar2(50))");
            TestHelper.streamTable(connection, "dbz8044");

            Configuration config = TestHelper.defaultConfig()
                    .with(OracleConnectorConfig.TABLE_INCLUDE_LIST, "DEBEZIUM\\.DBZ8044")
                    .with(OracleConnectorConfig.LOG_MINING_TRANSACTION_RETENTION_MS, "20000")
                    .build();

            final LogInterceptor logInterceptor = new LogInterceptor(BufferedLogMinerStreamingChangeEventSource.class);
            start(OracleConnector.class, config);
            assertConnectorIsRunning();

            waitForStreamingRunning(TestHelper.CONNECTOR_NAME, TestHelper.SERVER_NAME);

            connection.executeWithoutCommitting("INSERT INTO dbz8044 (id,data) values (1, 'test')");

            Awaitility.await()
                    .atMost(5, TimeUnit.MINUTES)
                    .until(() -> logInterceptor.containsMessage(" is being abandoned"));

            connection.commit();

            assertThat(logInterceptor.containsMessage(String.format(", 1 tables [%s.DEBEZIUM.DBZ8044]", TestHelper.getDatabaseName()))).isTrue();
        }
        finally {
            TestHelper.dropTable(connection, "dbz8044");
        }
    }

    @Test
    @FixFor("DBZ-1553")
    public void shouldAdvanceMiningWindowForLongRunningTransaction() throws Exception {
        TestHelper.dropTable(connection, "dbz1553");
        try {
            connection.execute("CREATE TABLE dbz1553 (id numeric(9,0) primary key, data varchar2(50))");
            TestHelper.streamTable(connection, "dbz1553");

            // Configure the connector with a 30 second window max
            Configuration config = getBufferImplementationConfig()
                    .with(OracleConnectorConfig.TABLE_INCLUDE_LIST, "DEBEZIUM\\.DBZ1553")
                    .with(OracleConnectorConfig.LOG_MINING_WINDOW_MAX_MS, "30000")
                    .with(OracleConnectorConfig.SNAPSHOT_MODE, OracleConnectorConfig.SnapshotMode.NO_DATA)
                    .build();

            final LogInterceptor logInterceptor = new LogInterceptor(BufferedLogMinerStreamingChangeEventSource.class);
            start(OracleConnector.class, config);
            assertConnectorIsRunning();

            waitForStreamingRunning(TestHelper.CONNECTOR_NAME, TestHelper.SERVER_NAME);

            // Start a long-running transaction that will not be committed
            connection.executeWithoutCommitting("INSERT INTO dbz1553 (id,data) values (1, 'long-running')");

            // Wait for the window threshold to be exceeded and the mining window to be advanced.
            // The log message should appear once the mining window lower bound is moved past the
            // long-running transaction.
            Awaitility.await()
                    .atMost(Duration.ofMinutes(2))
                    .pollInterval(Duration.ofSeconds(5))
                    .until(() -> logInterceptor.containsWarnMessage("Mining window lower bound advanced"));

            // Verify the warning message indicates the window was advanced due to the threshold
            assertThat(logInterceptor.containsWarnMessage("due to log.mining.window.max.ms threshold")).isTrue();

            // Now commit the long-running transaction
            connection.commit();

            // Consume the record to verify the transaction was fully captured
            SourceRecords records = consumeRecordsByTopic(1);
            assertThat(records.allRecordsInOrder()).hasSize(1);

            List<SourceRecord> tableRecords = records.recordsForTopic("server1.DEBEZIUM.DBZ1553");
            assertThat(tableRecords).hasSize(1);

            Struct after = ((Struct) tableRecords.get(0).value()).getStruct(Envelope.FieldName.AFTER);
            assertThat(after.get("ID")).isEqualTo(1);
            assertThat(after.get("DATA")).isEqualTo("long-running");
        }
        finally {
            TestHelper.dropTable(connection, "dbz1553");
        }
    }

    @Test
    @FixFor("debezium/dbz#1914")
    public void shouldRollbackToSavepointIdempotently() throws Exception {
        TestHelper.dropTable(connection, "dbz1914");
        try {
            connection.execute("CREATE TABLE dbz1914 (id numeric(9,0) primary key, data varchar2(50))");
            TestHelper.streamTable(connection, "dbz1914");

            Configuration config = getBufferImplementationConfig()
                    .with(OracleConnectorConfig.TABLE_INCLUDE_LIST, "DEBEZIUM\\.DBZ1914")
                    .with(OracleConnectorConfig.LOB_ENABLED, "true")
                    .build();
            start(OracleConnector.class, config);
            assertConnectorIsRunning();
            waitForStreamingRunning(TestHelper.CONNECTOR_NAME, TestHelper.SERVER_NAME);
            OracleMetricsHelper.waitForOffsetScnAfter(Scn.NULL);

            Scn offsetScn = Scn.valueOf(OracleMetricsHelper.getOffsetScn().toString());
            connection.executeWithoutCommitting(
                    "INSERT INTO dbz1914(id,data) VALUES (1,'insert 1')",
                    "SAVEPOINT s1",
                    "UPDATE dbz1914 SET data = 'update 1' WHERE id = 1",
                    "ROLLBACK TO SAVEPOINT s1");
            OracleMetricsHelper.waitForOffsetScnAfter(offsetScn);
            connection.executeWithoutCommitting("INSERT INTO dbz1914 (id,data) VALUES (2,'insert 2')");
            connection.commit();

            List<SourceRecord> tableRecords = consumeRecordsByTopic(1).recordsForTopic("server1.DEBEZIUM.DBZ1914");
            assertThat(tableRecords).hasSize(1);

            Struct after = ((Struct) tableRecords.get(0).value()).getStruct(Envelope.FieldName.AFTER);
            assertThat(after.get("ID")).isEqualTo(1);
            assertThat(after.get("DATA")).isEqualTo("insert 1");
        }
        finally {
            TestHelper.dropTable(connection, "dbz1914");
        }
    }

    @Test
    @FixFor("debezium/dbz#3048")
    public void shouldNotDuplicateOrLoseEventsOnRestartAfterRollback() throws Exception {
        TestHelper.dropTable(connection, "dbz3048");
        try {
            connection.execute("CREATE TABLE dbz3048 (id numeric(9,0) primary key, data varchar2(50))");
            TestHelper.streamTable(connection, "dbz3048");

            Configuration config = getBufferImplementationConfig()
                    .with(OracleConnectorConfig.TABLE_INCLUDE_LIST, "DEBEZIUM\\.DBZ3048")
                    .build();
            start(OracleConnector.class, config);
            assertConnectorIsRunning();
            waitForStreamingRunning(TestHelper.CONNECTOR_NAME, TestHelper.SERVER_NAME);

            connection.execute("INSERT INTO dbz3048 (id,data) VALUES (1,'committed')");

            List<SourceRecord> tableRecords = consumeRecordsByTopic(1).recordsForTopic("server1.DEBEZIUM.DBZ3048");
            assertThat(tableRecords).hasSize(1);
            final Struct value = (Struct) tableRecords.get(0).value();
            assertThat(value.getStruct(Envelope.FieldName.AFTER).get("ID")).isEqualTo(1);
            final Scn commitScn = Scn.valueOf(value.getStruct(Envelope.FieldName.SOURCE).getString(SourceInfo.COMMIT_SCN_KEY));

            connection.executeWithoutCommitting("INSERT INTO dbz3048 (id,data) VALUES (2,'rolled back')");
            connection.rollback();

            // Wait for the offset to move past the committed row before restarting. This smoke test only checks
            // that a restart after a rollback neither re-emits nor loses events; whether the offset advances to
            // the rollback itself is covered by the unit tests, since other commits in the database also move it.
            OracleMetricsHelper.waitForOffsetScnAfter(commitScn);
            assertNoRecordsToConsume();

            stopConnector();

            start(OracleConnector.class, config);
            assertConnectorIsRunning();
            waitForStreamingRunning(TestHelper.CONNECTOR_NAME, TestHelper.SERVER_NAME);

            connection.execute("INSERT INTO dbz3048 (id,data) VALUES (3,'after restart')");

            tableRecords = consumeRecordsByTopic(1).recordsForTopic("server1.DEBEZIUM.DBZ3048");
            assertThat(tableRecords).hasSize(1);
            assertThat(((Struct) tableRecords.get(0).value()).getStruct(Envelope.FieldName.AFTER).get("ID")).isEqualTo(3);
            assertNoRecordsToConsume();
        }
        finally {
            TestHelper.dropTable(connection, "dbz3048");
        }
    }

    // Rollback to savepoint - INSERT

    @Test
    @FixFor("debezium/dbz#1960")
    public void shouldRollbackInsertScalar() throws Exception {
        String tableName = "DBZ1960_01";
        String tableSpec = "(ID NUMERIC(9,0) PRIMARY KEY, STR0 VARCHAR(50))";
        String[] statements = new String[]{
                "SAVEPOINT s1",
                "INSERT INTO DBZ1960_01 (ID, STR0) VALUES (1, 'STR0-1-0')",
                "ROLLBACK TO SAVEPOINT s1",
                "INSERT INTO DBZ1960_01 (ID, STR0) VALUES (2, 'STR0-2-0')", };
        List<SourceRecord> tableRecords = execute(tableName, tableSpec, false, 1, statements);
        assertThat(tableRecords).hasSize(1);

        Struct after = ((Struct) tableRecords.get(0).value()).getStruct(Envelope.FieldName.AFTER);
        assertThat(after.get("ID")).isEqualTo(2);
        assertThat(after.get("STR0")).isEqualTo("STR0-2-0");
    }

    @Test
    @FixFor("debezium/dbz#1960")
    public void shouldRollbackInsertEmpty() throws Exception {
        String tableName = "DBZ1960_02";
        String tableSpec = "(ID NUMERIC(9,0) PRIMARY KEY, LOB0 CLOB)";
        String[] statements = new String[]{
                "SAVEPOINT s1",
                "INSERT INTO DBZ1960_02 (ID, LOB0) VALUES (1, EMPTY_CLOB())",
                "ROLLBACK TO SAVEPOINT s1",
                "INSERT INTO DBZ1960_02 (ID, LOB0) VALUES (2, 'LOB0-2-0')", };
        List<SourceRecord> tableRecords = execute(tableName, tableSpec, true, 1, statements);
        assertThat(tableRecords).hasSize(1);

        Struct after = ((Struct) tableRecords.get(0).value()).getStruct(Envelope.FieldName.AFTER);
        assertThat(after.get("ID")).isEqualTo(2);
        assertThat(after.get("LOB0")).isEqualTo("LOB0-2-0");
    }

    @Test
    @FixFor("debezium/dbz#1960")
    public void shouldRollbackInsertInline() throws Exception {
        String tableName = "DBZ1960_03";
        String tableSpec = "(ID NUMERIC(9,0) PRIMARY KEY, LOB0 CLOB)";
        String[] statements = new String[]{
                "SAVEPOINT s1",
                "INSERT INTO DBZ1960_03 (ID, LOB0) VALUES (1, 'LOB0-1-0')",
                "ROLLBACK TO SAVEPOINT s1",
                "INSERT INTO DBZ1960_03 (ID, LOB0) VALUES (2, 'LOB0-2-0')", };
        List<SourceRecord> tableRecords = execute(tableName, tableSpec, false, 1, statements);
        assertThat(tableRecords).hasSize(1);

        Struct after = ((Struct) tableRecords.get(0).value()).getStruct(Envelope.FieldName.AFTER);
        assertThat(after.get("ID")).isEqualTo(2);
        assertThat(after.get("LOB0")).isEqualTo("LOB0-2-0");
    }

    @Test
    @FixFor("debezium/dbz#1960")
    @SkipOnDatabaseParameter(parameterName = "max_string_size", value = "EXTENDED", matches = false, reason = "Requires max_string_size set to EXTENDED")
    public void shouldRollbackInsertOutOfLineExt() throws Exception {
        shouldRollbackInsertOutOfLine("VARCHAR2(8000)");
    }

    @Test
    @FixFor("debezium/dbz#1960")
    @SkipOnDatabaseParameter(parameterName = "max_string_size", value = "EXTENDED", matches = true, reason = "Fallback test for max_string_size!=EXTENDED")
    public void shouldRollbackInsertOutOfLineLob() throws Exception {
        shouldRollbackInsertOutOfLine("CLOB");
    }

    private void shouldRollbackInsertOutOfLine(String extType) throws Exception {
        String tableName = "DBZ1960_04";
        String tableSpec = "(ID NUMERIC(9,0) PRIMARY KEY, XML0 XMLTYPE, LOB0 CLOB, EXT0 %s)".formatted(extType);
        String[] statements = new String[]{
                "SAVEPOINT s1",
                "INSERT INTO DBZ1960_04 (ID, XML0, LOB0, EXT0) VALUES (1, XMLTYPE('<XML0><ID>1</ID><V>0</V></XML0>'), RPAD('LOB0-1-', 1985, '0'), RPAD('EXT0-1-', 4000, '0'))",
                "ROLLBACK TO SAVEPOINT s1",
                "INSERT INTO DBZ1960_04 (ID, XML0, LOB0, EXT0) VALUES (2, XMLTYPE('<XML0><ID>2</ID><V>0</V></XML0>'), 'LOB0-2-0', 'EXT0-2-0')", };
        List<SourceRecord> tableRecords = execute(tableName, tableSpec, true, 1, statements);
        assertThat(tableRecords).hasSize(1);

        Struct after = ((Struct) tableRecords.get(0).value()).getStruct(Envelope.FieldName.AFTER);
        assertThat(after.get("ID")).isEqualTo(2);
        assertThat(after.get("XML0")).isEqualTo("<XML0><ID>2</ID><V>0</V></XML0>");
        assertThat(after.get("LOB0")).isEqualTo("LOB0-2-0");
        assertThat(after.get("EXT0")).isEqualTo("EXT0-2-0");
    }

    @Test
    @FixFor("debezium/dbz#1960")
    @SkipOnDatabaseParameter(parameterName = "max_string_size", value = "EXTENDED", matches = false, reason = "Requires max_string_size set to EXTENDED")
    public void shouldRollbackInsertInlineAndOutOfLineExt() throws Exception {
        shouldRollbackInsertInlineAndOutOfLine("VARCHAR2(8000)");
    }

    @Test
    @FixFor("debezium/dbz#1960")
    @SkipOnDatabaseParameter(parameterName = "max_string_size", value = "EXTENDED", matches = true, reason = "Fallback test for max_string_size!=EXTENDED")
    public void shouldRollbackInsertInlineAndOutOfLineLob() throws Exception {
        shouldRollbackInsertInlineAndOutOfLine("CLOB");
    }

    private void shouldRollbackInsertInlineAndOutOfLine(String extType) throws Exception {
        String tableName = "DBZ1960_05";
        String tableSpec = "(ID NUMERIC(9,0) PRIMARY KEY, EXT0 %s, XML0 XMLTYPE, LOB0 CLOB, LOB1 CLOB)".formatted(extType);
        String[] statements = new String[]{
                "SAVEPOINT s1",
                "INSERT INTO DBZ1960_05 (ID, EXT0, XML0, LOB0, LOB1) VALUES (1, RPAD('EXT0-1-', 4000, '0'), XMLTYPE('<XML0><ID>1</ID><V>0</V></XML0>'), RPAD('LOB0-1-', 1985, '0'), 'LOB1-1-0')",
                "ROLLBACK TO SAVEPOINT s1",
                "INSERT INTO DBZ1960_05 (ID, EXT0, XML0, LOB0, LOB1) VALUES (2, 'EXT0-2-0', XMLTYPE('<XML0><ID>2</ID><V>0</V></XML0>'), 'LOB0-2-0', 'LOB1-2-0')", };
        List<SourceRecord> tableRecords = execute(tableName, tableSpec, false, 1, statements);
        assertThat(tableRecords).hasSize(1);

        Struct after = ((Struct) tableRecords.get(0).value()).getStruct(Envelope.FieldName.AFTER);
        assertThat(after.get("ID")).isEqualTo(2);
        assertThat(after.get("EXT0")).isEqualTo("EXT0-2-0");
        assertThat(after.get("XML0")).isEqualTo("<XML0><ID>2</ID><V>0</V></XML0>");
        assertThat(after.get("LOB0")).isEqualTo("LOB0-2-0");
        assertThat(after.get("LOB1")).isEqualTo("LOB1-2-0");
    }

    // Rollback to savepoint - UPDATE

    @Test
    @FixFor("debezium/dbz#1960")
    public void shouldRollbackUpdateScalar() throws Exception {
        String tableName = "DBZ1960_06";
        String tableSpec = "(ID NUMERIC(9,0) PRIMARY KEY, STR0 VARCHAR(50))";
        String[] statements = new String[]{
                "INSERT INTO DBZ1960_06 (ID, STR0) VALUES (1, 'STR0-1-0')",
                "SAVEPOINT s1",
                "UPDATE DBZ1960_06 SET STR0 = 'STR0-1-1' WHERE ID = 1",
                "ROLLBACK TO SAVEPOINT s1",
                "INSERT INTO DBZ1960_06 (ID) VALUES (2)", };
        List<SourceRecord> tableRecords = execute(tableName, tableSpec, false, 2, statements);
        assertThat(tableRecords).hasSize(2);

        Struct after = ((Struct) tableRecords.get(0).value()).getStruct(Envelope.FieldName.AFTER);
        assertThat(after.get("ID")).isEqualTo(1);
        assertThat(after.get("STR0")).isEqualTo("STR0-1-0");
        assertThat(((Struct) tableRecords.get(1).value()).getStruct(Envelope.FieldName.AFTER).get("ID")).isEqualTo(2);
    }

    @Test
    @FixFor("debezium/dbz#1960")
    public void shouldRollbackUpdateEmpty() throws Exception {
        String tableName = "DBZ1960_07";
        String tableSpec = "(ID NUMERIC(9,0) PRIMARY KEY, LOB0 CLOB)";
        String[] statements = new String[]{
                "INSERT INTO DBZ1960_07 (ID, LOB0) VALUES (1, NULL)",
                "SAVEPOINT s1",
                "UPDATE DBZ1960_07 SET LOB0 = EMPTY_CLOB() WHERE ID = 1",
                "ROLLBACK TO SAVEPOINT s1",
                "INSERT INTO DBZ1960_07 (ID) VALUES (2)", };
        List<SourceRecord> tableRecords = execute(tableName, tableSpec, true, 2, statements);
        assertThat(tableRecords).hasSize(2);

        Struct after = ((Struct) tableRecords.get(0).value()).getStruct(Envelope.FieldName.AFTER);
        assertThat(after.get("ID")).isEqualTo(1);
        assertThat(after.get("LOB0")).isEqualTo(null);
        assertThat(((Struct) tableRecords.get(1).value()).getStruct(Envelope.FieldName.AFTER).get("ID")).isEqualTo(2);
    }

    @Test
    @FixFor("debezium/dbz#1960")
    public void shouldRollbackUpdateInline() throws Exception {
        String tableName = "DBZ1960_08";
        String tableSpec = "(ID NUMERIC(9,0) PRIMARY KEY, LOB0 CLOB)";
        String[] statements = new String[]{
                "INSERT INTO DBZ1960_08 (ID, LOB0) VALUES (1, 'LOB0-1-0')",
                "SAVEPOINT s1",
                "UPDATE DBZ1960_08 SET LOB0 = 'LOB0-1-1' WHERE ID = 1",
                "ROLLBACK TO SAVEPOINT s1",
                "INSERT INTO DBZ1960_08 (ID) VALUES (2)", };
        List<SourceRecord> tableRecords = execute(tableName, tableSpec, false, 2, statements);
        assertThat(tableRecords).hasSize(2);

        Struct after = ((Struct) tableRecords.get(0).value()).getStruct(Envelope.FieldName.AFTER);
        assertThat(after.get("ID")).isEqualTo(1);
        assertThat(after.get("LOB0")).isEqualTo("LOB0-1-0");
        assertThat(((Struct) tableRecords.get(1).value()).getStruct(Envelope.FieldName.AFTER).get("ID")).isEqualTo(2);
    }

    @Test
    @FixFor("debezium/dbz#1960")
    @SkipOnDatabaseParameter(parameterName = "max_string_size", value = "EXTENDED", matches = false, reason = "Requires max_string_size set to EXTENDED")
    public void shouldRollbackUpdateOutOfLineExt() throws Exception {
        shouldRollbackUpdateOutOfLine("VARCHAR2(8000)");
    }

    @Test
    @FixFor("debezium/dbz#1960")
    @SkipOnDatabaseParameter(parameterName = "max_string_size", value = "EXTENDED", matches = true, reason = "Fallback test for max_string_size!=EXTENDED")
    public void shouldRollbackUpdateOutOfLineLob() throws Exception {
        shouldRollbackUpdateOutOfLine("CLOB");
    }

    private void shouldRollbackUpdateOutOfLine(String extType) throws Exception {
        String tableName = "DBZ1960_09";
        String tableSpec = "(ID NUMERIC(9,0) PRIMARY KEY, XML0 XMLTYPE, LOB0 CLOB, EXT0 %s)".formatted(extType);
        String[] statements = new String[]{
                "INSERT INTO DBZ1960_09 (ID, XML0, LOB0, EXT0) VALUES (1, XMLTYPE('<XML0><ID>1</ID><V>0</V></XML0>'), 'LOB0-1-0', 'EXT0-1-0')",
                "SAVEPOINT s1",
                "UPDATE DBZ1960_09 SET XML0 = XMLTYPE('<XML0><ID>1</ID><V>1</V></XML0>'), LOB0 = RPAD('LOB0-1-', 1985, '1'), EXT0 = RPAD('EXT0-1-', 4000, '1') WHERE ID = 1",
                "ROLLBACK TO SAVEPOINT s1",
                "INSERT INTO DBZ1960_09 (ID) VALUES (2)", };
        List<SourceRecord> tableRecords = execute(tableName, tableSpec, true, 2, statements);
        assertThat(tableRecords).hasSize(2);

        Struct after = ((Struct) tableRecords.get(0).value()).getStruct(Envelope.FieldName.AFTER);
        assertThat(after.get("ID")).isEqualTo(1);
        assertThat(after.get("XML0")).isEqualTo("<XML0><ID>1</ID><V>0</V></XML0>");
        assertThat(after.get("LOB0")).isEqualTo("LOB0-1-0");
        assertThat(after.get("EXT0")).isEqualTo("EXT0-1-0");
        assertThat(((Struct) tableRecords.get(1).value()).getStruct(Envelope.FieldName.AFTER).get("ID")).isEqualTo(2);
    }

    @Test
    @FixFor("debezium/dbz#1960")
    public void shouldRollbackUpdateXml() throws Exception {
        String tableName = "DBZ1960_10";
        String tableSpec = "(ID NUMERIC(9,0) PRIMARY KEY, XML0 XMLTYPE)";
        String[] statements = new String[]{
                "INSERT INTO DBZ1960_10 (ID, XML0) VALUES (1, '<XML0><ID>1</ID><V>0</V></XML0>')",
                "SAVEPOINT s1",
                "UPDATE DBZ1960_10 SET XML0 = XMLTYPE('<XML0><ID>1</ID><V>1</V></XML0>') WHERE ID = 1",
                "ROLLBACK TO SAVEPOINT s1",
                "INSERT INTO DBZ1960_10 (ID) VALUES (2)", };
        List<SourceRecord> tableRecords = execute(tableName, tableSpec, true, 2, statements);
        assertThat(tableRecords).hasSize(2);

        Struct after = ((Struct) tableRecords.get(0).value()).getStruct(Envelope.FieldName.AFTER);
        assertThat(after.get("ID")).isEqualTo(1);
        assertThat(after.get("XML0")).isEqualTo("<XML0><ID>1</ID><V>0</V></XML0>");
        assertThat(((Struct) tableRecords.get(1).value()).getStruct(Envelope.FieldName.AFTER).get("ID")).isEqualTo(2);
    }

    @Test
    @FixFor("debezium/dbz#1960")
    @SkipOnDatabaseParameter(parameterName = "max_string_size", value = "EXTENDED", matches = false, reason = "Requires max_string_size set to EXTENDED")
    public void shouldRollbackUpdateScalarAndOutOfLineExt() throws Exception {
        shouldRollbackUpdateScalarAndOutOfLine("VARCHAR2(8000)");
    }

    @Test
    @FixFor("debezium/dbz#1960")
    @SkipOnDatabaseParameter(parameterName = "max_string_size", value = "EXTENDED", matches = true, reason = "Fallback test for max_string_size!=EXTENDED")
    public void shouldRollbackUpdateScalarAndOutOfLineLob() throws Exception {
        shouldRollbackUpdateScalarAndOutOfLine("CLOB");
    }

    private void shouldRollbackUpdateScalarAndOutOfLine(String extType) throws Exception {
        String tableName = "DBZ1960_11";
        String tableSpec = "(ID NUMERIC(9,0) PRIMARY KEY, STR0 VARCHAR2(50), XML0 XMLTYPE, LOB0 CLOB, EXT0 %s)".formatted(extType);
        String[] statements = new String[]{
                "INSERT INTO DBZ1960_11 (ID, STR0, EXT0, LOB0) VALUES (1, 'STR0-1-0', 'EXT0-1-0', 'LOB0-1-0')",
                "SAVEPOINT s1",
                "UPDATE DBZ1960_11 SET STR0 = 'STR0-1-1', XML0 = XMLTYPE('<XML0><ID>1</ID><V>1</V></XML0>'), EXT0 = RPAD('EXT0-1-', 4000, '1'), LOB0 = RPAD('LOB0-1-', 1985, '1') WHERE ID = 1",
                "ROLLBACK TO SAVEPOINT s1",
                "INSERT INTO DBZ1960_11 (ID) VALUES (2)", };
        List<SourceRecord> tableRecords = execute(tableName, tableSpec, true, 2, statements);
        assertThat(tableRecords).hasSize(2);

        Struct after = ((Struct) tableRecords.get(0).value()).getStruct(Envelope.FieldName.AFTER);
        assertThat(after.get("ID")).isEqualTo(1);
        assertThat(after.get("STR0")).isEqualTo("STR0-1-0");
        assertThat(after.get("XML0")).isEqualTo(null);
        assertThat(after.get("LOB0")).isEqualTo("LOB0-1-0");
        assertThat(after.get("EXT0")).isEqualTo("EXT0-1-0");
        assertThat(((Struct) tableRecords.get(1).value()).getStruct(Envelope.FieldName.AFTER).get("ID")).isEqualTo(2);
    }

    @Test
    @FixFor("debezium/dbz#1960")
    public void shouldRollbackUpdateScalarAndXml() throws Exception {
        String tableName = "DBZ1960_12";
        String tableSpec = "(ID NUMERIC(9,0) PRIMARY KEY, STR0 VARCHAR2(50), XML0 XMLTYPE)";
        String[] statements = new String[]{
                "INSERT INTO DBZ1960_12 (ID, STR0, XML0) VALUES (1, 'STR0-1-0', XMLTYPE('<XML0><ID>1</ID><V>0</V></XML0>'))",
                "SAVEPOINT s1",
                "UPDATE DBZ1960_12 SET STR0 = 'STR0-1-1', XML0 = XMLTYPE('<XML0><ID>1</ID><V>1</V></XML0>') WHERE ID = 1",
                "ROLLBACK TO SAVEPOINT s1",
                "INSERT INTO DBZ1960_12 (ID) VALUES (2)", };
        List<SourceRecord> tableRecords = execute(tableName, tableSpec, true, 2, statements);
        assertThat(tableRecords).hasSize(2);

        Struct after = ((Struct) tableRecords.get(0).value()).getStruct(Envelope.FieldName.AFTER);
        assertThat(after.get("ID")).isEqualTo(1);
        assertThat(after.get("STR0")).isEqualTo("STR0-1-0");
        assertThat(after.get("XML0")).isEqualTo("<XML0><ID>1</ID><V>0</V></XML0>");
        assertThat(((Struct) tableRecords.get(1).value()).getStruct(Envelope.FieldName.AFTER).get("ID")).isEqualTo(2);
    }

    @Test
    @FixFor("debezium/dbz#1960")
    @SkipOnDatabaseParameter(parameterName = "max_string_size", value = "EXTENDED", matches = false, reason = "Requires max_string_size set to EXTENDED")
    public void shouldRollbackUpdateInlineAndOutOfLineExt() throws Exception {
        shouldRollbackUpdateInlineAndOutOfLine("VARCHAR2(8000)");
    }

    @Test
    @FixFor("debezium/dbz#1960")
    @SkipOnDatabaseParameter(parameterName = "max_string_size", value = "EXTENDED", matches = true, reason = "Fallback test for max_string_size!=EXTENDED")
    public void shouldRollbackUpdateInlineAndOutOfLineLob() throws Exception {
        shouldRollbackUpdateInlineAndOutOfLine("CLOB");
    }

    private void shouldRollbackUpdateInlineAndOutOfLine(String extType) throws Exception {
        String tableName = "DBZ1960_13";
        String tableSpec = "(ID NUMERIC(9,0) PRIMARY KEY, LOB0 CLOB, XML0 XMLTYPE, LOB1 CLOB, EXT0 %s)".formatted(extType);
        String[] statements = new String[]{
                "INSERT INTO DBZ1960_13 (ID, LOB0, XML0, EXT0, LOB1) VALUES (1, 'LOB0-1-0', XMLTYPE('<XML0><ID>1</ID><V>0</V></XML0>'), 'EXT0-1-0', 'LOB1-1-0')",
                "SAVEPOINT s1",
                "UPDATE DBZ1960_13 SET LOB0 = RPAD('LOB0-1-', 1985, '1'), XML0 = XMLTYPE('<XML0><ID>1</ID><V>1</V></XML0>'), EXT0 = RPAD('EXT0-1-', 4000, '1'), LOB1 = 'LOB1-1-1' WHERE ID = 1",
                "ROLLBACK TO SAVEPOINT s1",
                "INSERT INTO DBZ1960_13 (ID) VALUES (2)", };
        List<SourceRecord> tableRecords = execute(tableName, tableSpec, true, 2, statements);
        assertThat(tableRecords).hasSize(2);

        Struct after = ((Struct) tableRecords.get(0).value()).getStruct(Envelope.FieldName.AFTER);
        assertThat(after.get("ID")).isEqualTo(1);
        assertThat(after.get("LOB0")).isEqualTo("LOB0-1-0");
        assertThat(after.get("XML0")).isEqualTo("<XML0><ID>1</ID><V>0</V></XML0>");
        assertThat(after.get("LOB1")).isEqualTo("LOB1-1-0");
        assertThat(after.get("EXT0")).isEqualTo("EXT0-1-0");
        assertThat(((Struct) tableRecords.get(1).value()).getStruct(Envelope.FieldName.AFTER).get("ID")).isEqualTo(2);
    }

    @Test
    @FixFor("debezium/dbz#1960")
    @SkipOnDatabaseParameter(parameterName = "max_string_size", value = "EXTENDED", matches = false, reason = "Requires max_string_size set to EXTENDED")
    public void shouldRollbackUpdateScalarAndInlineAndOutOfLineExt() throws Exception {
        shouldRollbackUpdateScalarAndInlineAndOutOfLine("VARCHAR2(8000)");
    }

    @Test
    @FixFor("debezium/dbz#1960")
    @SkipOnDatabaseParameter(parameterName = "max_string_size", value = "EXTENDED", matches = true, reason = "Fallback test for max_string_size!=EXTENDED")
    public void shouldRollbackUpdateScalarAndInlineAndOutOfLineLob() throws Exception {
        shouldRollbackUpdateScalarAndInlineAndOutOfLine("CLOB");
    }

    private void shouldRollbackUpdateScalarAndInlineAndOutOfLine(String extType) throws Exception {
        String tableName = "DBZ1960_14";
        String tableSpec = "(ID NUMERIC(9,0) PRIMARY KEY, STR0 VARCHAR2(50), LOB0 CLOB, XML0 XMLTYPE, LOB1 CLOB, EXT0 %s)".formatted(extType);
        String[] statements = new String[]{
                "INSERT INTO DBZ1960_14 (ID, STR0, LOB0, EXT0, LOB1) VALUES (1, 'STR0-1-0', 'LOB0-1-0', 'EXT0-1-0', 'LOB1-1-0')",
                "SAVEPOINT s1",
                "UPDATE DBZ1960_14 SET STR0 = 'STR0-1-1', EXT0 = RPAD('EXT0-1-', 4000, '1'), XML0 = XMLTYPE('<XML0><ID>1</ID><V>1</V></XML0>'), LOB0 = RPAD('LOB0-1-', 1985, '1'), LOB1 = 'LOB1-1-1' WHERE ID = 1",
                "ROLLBACK TO SAVEPOINT s1",
                "INSERT INTO DBZ1960_14 (ID) VALUES (2)", };
        List<SourceRecord> tableRecords = execute(tableName, tableSpec, false, 2, statements);
        assertThat(tableRecords).hasSize(2);

        Struct after = ((Struct) tableRecords.get(0).value()).getStruct(Envelope.FieldName.AFTER);
        assertThat(after.get("ID")).isEqualTo(1);
        assertThat(after.get("STR0")).isEqualTo("STR0-1-0");
        assertThat(after.get("LOB0")).isEqualTo("LOB0-1-0");
        assertThat(after.get("XML0")).isEqualTo(null);
        assertThat(after.get("LOB1")).isEqualTo("LOB1-1-0");
        assertThat(after.get("EXT0")).isEqualTo("EXT0-1-0");
        assertThat(((Struct) tableRecords.get(1).value()).getStruct(Envelope.FieldName.AFTER).get("ID")).isEqualTo(2);
    }

    @Test
    @FixFor("debezium/dbz#1960")
    public void shouldRollbackLobWrite() throws Exception {
        String tableName = "DBZ1960_15";
        String tableSpec = "(ID NUMERIC(9,0) PRIMARY KEY, LOB0 CLOB)";
        String[] statements = new String[]{
                "INSERT INTO DBZ1960_15 (ID, LOB0) VALUES (1, 'LOB0-1-0')",
                "SAVEPOINT s1",
                "DECLARE\n" +
                        "  loc CLOB;\n" +
                        "BEGIN\n" +
                        "  SELECT LOB0 INTO loc FROM DBZ1960_15 WHERE ID = 1 FOR UPDATE;\n" +
                        "  DBMS_LOB.WRITE(loc, 1985, 1, RPAD('LOB0-1-', 1985, '1'));\n" +
                        "END;",
                "ROLLBACK TO SAVEPOINT s1",
                "INSERT INTO DBZ1960_15(ID) VALUES (2)", };
        List<SourceRecord> tableRecords = execute(tableName, tableSpec, true, 2, statements);
        assertThat(tableRecords).hasSize(2);

        Struct after = ((Struct) tableRecords.get(0).value()).getStruct(Envelope.FieldName.AFTER);
        assertThat(after.get("ID")).isEqualTo(1);
        assertThat(after.get("LOB0")).isEqualTo("LOB0-1-0");
        assertThat(((Struct) tableRecords.get(1).value()).getStruct(Envelope.FieldName.AFTER).get("ID")).isEqualTo(2);
    }

    @Test
    @FixFor("debezium/dbz#1960")
    public void shouldRollbackLobTrim() throws Exception {
        String tableName = "DBZ1960_16";
        String tableSpec = "(ID NUMERIC(9,0) PRIMARY KEY, LOB0 CLOB)";
        String[] statements = new String[]{
                "INSERT INTO DBZ1960_16 (ID, LOB0) VALUES (1, 'LOB0-1-00')",
                "SAVEPOINT s1",
                "DECLARE\n" +
                        "  loc CLOB;\n" +
                        "BEGIN\n" +
                        "  SELECT LOB0 INTO loc FROM DBZ1960_16 WHERE ID = 1 FOR UPDATE;\n" +
                        "  DBMS_LOB.TRIM(loc, 8);\n" +
                        "END;",
                "ROLLBACK TO SAVEPOINT s1",
                "INSERT INTO DBZ1960_16(ID) VALUES (2)", };
        List<SourceRecord> tableRecords = execute(tableName, tableSpec, true, 2, statements);
        assertThat(tableRecords).hasSize(2);

        Struct after = ((Struct) tableRecords.get(0).value()).getStruct(Envelope.FieldName.AFTER);
        assertThat(after.get("ID")).isEqualTo(1);
        assertThat(after.get("LOB0")).isEqualTo("LOB0-1-00");
        assertThat(((Struct) tableRecords.get(1).value()).getStruct(Envelope.FieldName.AFTER).get("ID")).isEqualTo(2);
    }

    // Rollback to savepoint - DELETE

    @Test
    @FixFor("debezium/dbz#1960")
    @SkipOnDatabaseParameter(parameterName = "max_string_size", value = "EXTENDED", matches = false, reason = "Requires max_string_size set to EXTENDED")
    public void shouldRollbackDeleteExt() throws Exception {
        shouldRollbackDelete("VARCHAR2(8000)");
    }

    @Test
    @FixFor("debezium/dbz#1960")
    @SkipOnDatabaseParameter(parameterName = "max_string_size", value = "EXTENDED", matches = true, reason = "Fallback test for max_string_size!=EXTENDED")
    public void shouldRollbackDeleteLob() throws Exception {
        shouldRollbackDelete("CLOB");
    }

    private void shouldRollbackDelete(String extType) throws Exception {
        String tableName = "DBZ1960_17";
        String tableSpec = "(ID NUMERIC(9,0) PRIMARY KEY, STR0 VARCHAR2(50), LOB0 CLOB, XML0 XMLTYPE, LOB1 CLOB, EXT0 %s)".formatted(extType);
        String[] statements = new String[]{
                "INSERT INTO DBZ1960_17 (ID, STR0, LOB0, XML0, EXT0, LOB1) VALUES (1, 'STR0-1-0', RPAD('LOB0-1-', 1985, '0'), XMLTYPE('<XML0><ID>1</ID><V>0</V></XML0>'), RPAD('EXT0-1-', 4000, '0'), 'LOB1-1-0')",
                "SAVEPOINT s1",
                "DELETE FROM DBZ1960_17 WHERE ID = 1",
                "ROLLBACK TO SAVEPOINT s1",
                "INSERT INTO DBZ1960_17 (ID) VALUES (2)", };
        List<SourceRecord> tableRecords = execute(tableName, tableSpec, false, 2, statements);
        assertThat(tableRecords).hasSize(2);

        Struct after = ((Struct) tableRecords.get(0).value()).getStruct(Envelope.FieldName.AFTER);
        assertThat(after.get("ID")).isEqualTo(1);
        assertThat(after.get("STR0")).isEqualTo("STR0-1-0");
        assertThat(after.get("LOB0")).isEqualTo("LOB0-1-" + "0".repeat(1978));
        assertThat(after.get("XML0")).isEqualTo("<XML0><ID>1</ID><V>0</V></XML0>");
        assertThat(after.get("LOB1")).isEqualTo("LOB1-1-0");
        assertThat(after.get("EXT0")).isEqualTo("EXT0-1-" + "0".repeat(3993));
        assertThat(((Struct) tableRecords.get(1).value()).getStruct(Envelope.FieldName.AFTER).get("ID")).isEqualTo(2);
    }

    // Rollback to savepoint - Multiple statements

    @Test
    @FixFor("debezium/dbz#1960")
    public void shouldRollbacks() throws Exception {
        String tableName = "DBZ1960_18";
        String tableSpec = "(ID NUMERIC(9,0) PRIMARY KEY, STR0 VARCHAR2(50))";
        String[] statements = new String[]{
                "INSERT INTO DBZ1960_18 (ID, STR0) VALUES (1, 'STR0-1-0')",
                "INSERT INTO DBZ1960_18 (ID, STR0) VALUES (2, 'STR0-2-0')",
                "SAVEPOINT s1",
                "INSERT INTO DBZ1960_18 (ID, STR0) VALUES (3, 'STR0-3-0')",
                "UPDATE DBZ1960_18 SET STR0 = 'STR0-2-1' WHERE ID = 2",
                "DELETE FROM DBZ1960_18 WHERE ID = 1",
                "ROLLBACK TO SAVEPOINT s1",
                "INSERT INTO DBZ1960_18 (ID, STR0) VALUES (4, 'STR0-4-0')", };
        List<SourceRecord> tableRecords = execute(tableName, tableSpec, false, 3, statements);
        assertThat(tableRecords).hasSize(3);

        Struct after = ((Struct) tableRecords.get(0).value()).getStruct(Envelope.FieldName.AFTER);
        assertThat(after.get("ID")).isEqualTo(1);
        assertThat(after.get("STR0")).isEqualTo("STR0-1-0");
        after = ((Struct) tableRecords.get(1).value()).getStruct(Envelope.FieldName.AFTER);
        assertThat(after.get("ID")).isEqualTo(2);
        assertThat(after.get("STR0")).isEqualTo("STR0-2-0");
        after = ((Struct) tableRecords.get(2).value()).getStruct(Envelope.FieldName.AFTER);
        assertThat(after.get("ID")).isEqualTo(4);
        assertThat(after.get("STR0")).isEqualTo("STR0-4-0");
    }

    @Test
    @FixFor("debezium/dbz#3226")
    public void shouldRollbackMultiRowInserts() throws Exception {
        String tableName = "DBZ3226_1";
        String tableSpec = "(ID NUMERIC(9,0) PRIMARY KEY, STR0 VARCHAR2(50))";
        String[] statements = new String[]{
                "INSERT INTO DBZ3226_1 (ID, STR0) VALUES (1, 'STR0-1-0')",
                "SAVEPOINT s1",
                "INSERT INTO DBZ3226_1 (ID, STR0) VALUES (2, 'STR0-2-0')",
                "INSERT INTO DBZ3226_1 (ID, STR0) SELECT 10 + LEVEL, 'STR0-1' || LEVEL || '-0' FROM DUAL CONNECT BY LEVEL <= 3",
                "INSERT INTO DBZ3226_1 (ID, STR0) SELECT 20 + LEVEL, 'STR0-2' || LEVEL || '-0' FROM DUAL CONNECT BY LEVEL <= 3",
                "ROLLBACK TO SAVEPOINT s1",
                "INSERT INTO DBZ3226_1 (ID, STR0) VALUES (3, 'STR0-3-0')", };
        List<SourceRecord> tableRecords = execute(tableName, tableSpec, false, 2, statements);
        assertThat(tableRecords).hasSize(2);

        Struct after = ((Struct) tableRecords.get(0).value()).getStruct(Envelope.FieldName.AFTER);
        assertThat(after.get("ID")).isEqualTo(1);
        assertThat(after.get("STR0")).isEqualTo("STR0-1-0");
        after = ((Struct) tableRecords.get(1).value()).getStruct(Envelope.FieldName.AFTER);
        assertThat(after.get("ID")).isEqualTo(3);
        assertThat(after.get("STR0")).isEqualTo("STR0-3-0");
    }

    @Test
    @FixFor("debezium/dbz#3226")
    public void shouldRollbackMultiRowInsertEmpty() throws Exception {
        String tableName = "DBZ3226_2";
        String tableSpec = "(ID NUMERIC(9,0) PRIMARY KEY, LOB0 CLOB)";
        String[] statements = new String[]{
                "SAVEPOINT s1",
                "INSERT INTO DBZ3226_2 (ID, LOB0) SELECT 10 + LEVEL, EMPTY_CLOB() FROM DUAL CONNECT BY LEVEL <= 3",
                "ROLLBACK TO SAVEPOINT s1",
                "INSERT INTO DBZ3226_2 (ID, LOB0) VALUES (2, 'LOB0-2-0')", };
        List<SourceRecord> tableRecords = execute(tableName, tableSpec, true, 1, statements);
        assertThat(tableRecords).hasSize(1);

        Struct after = ((Struct) tableRecords.get(0).value()).getStruct(Envelope.FieldName.AFTER);
        assertThat(after.get("ID")).isEqualTo(2);
        assertThat(after.get("LOB0")).isEqualTo("LOB0-2-0");
    }

    @Test
    @FixFor("debezium/dbz#3226")
    public void shouldRollbackMultiRowInsertInline() throws Exception {
        String tableName = "DBZ3226_3";
        String tableSpec = "(ID NUMERIC(9,0) PRIMARY KEY, LOB0 CLOB)";
        String[] statements = new String[]{
                "SAVEPOINT s1",
                "INSERT INTO DBZ3226_3 (ID, LOB0) SELECT 10 + LEVEL, 'LOB0-1' || LEVEL || '-0' FROM DUAL CONNECT BY LEVEL <= 3",
                "ROLLBACK TO SAVEPOINT s1",
                "INSERT INTO DBZ3226_3 (ID, LOB0) VALUES (2, 'LOB0-2-0')", };
        List<SourceRecord> tableRecords = execute(tableName, tableSpec, false, 1, statements);
        assertThat(tableRecords).hasSize(1);

        Struct after = ((Struct) tableRecords.get(0).value()).getStruct(Envelope.FieldName.AFTER);
        assertThat(after.get("ID")).isEqualTo(2);
        assertThat(after.get("LOB0")).isEqualTo("LOB0-2-0");
    }

    @Test
    @FixFor("debezium/dbz#3226")
    public void shouldRollbackMultiRowInsertOutOfLine() throws Exception {
        String tableName = "DBZ3226_4";
        String tableSpec = "(ID NUMERIC(9,0) PRIMARY KEY, LOB0 CLOB)";
        String[] statements = new String[]{
                "SAVEPOINT s1",
                "INSERT INTO DBZ3226_4 (ID, LOB0) SELECT 10 + LEVEL, TO_CLOB(RPAD('LOB0-1-', 4000, '0')) || RPAD('LOB0-1-', 2000, '0') FROM DUAL CONNECT BY LEVEL <= 3",
                "ROLLBACK TO SAVEPOINT s1",
                "INSERT INTO DBZ3226_4 (ID, LOB0) VALUES (2, 'LOB0-2-0')", };
        List<SourceRecord> tableRecords = execute(tableName, tableSpec, true, 1, statements);
        assertThat(tableRecords).hasSize(1);

        Struct after = ((Struct) tableRecords.get(0).value()).getStruct(Envelope.FieldName.AFTER);
        assertThat(after.get("ID")).isEqualTo(2);
        assertThat(after.get("LOB0")).isEqualTo("LOB0-2-0");
    }

    // Rollback to savepoint - Supported without INTERNAL

    @Test
    @FixFor("debezium/dbz#1960")
    @Disabled(WITHOUT_INTERNAL_EVENTS)
    public void shouldRollbackUpdateOutOfLineWithoutInternal() throws Exception {
        String tableName = "DBZ1960_19";
        String tableSpec = "(ID NUMERIC(9,0) PRIMARY KEY, LOB0 CLOB)";
        String[] statements = new String[]{
                "INSERT INTO DBZ1960_19 (ID, LOB0) VALUES (1, 'LOB0-1-0')",
                "SAVEPOINT s1",
                "UPDATE DBZ1960_19 SET LOB0 = RPAD('LOB0-1-', 1985, '0') WHERE ID = 1",
                "ROLLBACK TO SAVEPOINT s1",
                "INSERT INTO DBZ1960_19 (ID) VALUES (2)", };
        List<SourceRecord> tableRecords = execute(tableName, tableSpec, false, 2, statements);
        assertThat(tableRecords).hasSize(2);

        Struct after = ((Struct) tableRecords.get(0).value()).getStruct(Envelope.FieldName.AFTER);
        assertThat(after.get("ID")).isEqualTo(1);
        assertThat(after.get("LOB0")).isEqualTo("LOB0-1-0");
        assertThat(((Struct) tableRecords.get(1).value()).getStruct(Envelope.FieldName.AFTER).get("ID")).isEqualTo(2);
    }

    @Test
    @FixFor("debezium/dbz#1960")
    @Disabled(WITHOUT_INTERNAL_EVENTS)
    public void shouldInsertEmptyWithoutInternalAndRollbackUpdateScalar() throws Exception {
        String tableName = "DBZ1960_20";
        String tableSpec = "(ID NUMERIC(9,0) PRIMARY KEY, STR0 VARCHAR2(50), LOB0 CLOB)";
        String[] statements = new String[]{
                "INSERT INTO DBZ1960_20 (ID, STR0, LOB0) VALUES (1, 'STR0-1-0', EMPTY_CLOB())",
                "SAVEPOINT s1",
                "UPDATE DBZ1960_20 SET STR0 = 'STR0-1-1' WHERE ID = 1",
                "ROLLBACK TO SAVEPOINT s1",
                "INSERT INTO DBZ1960_20 (ID) VALUES (2)", };
        List<SourceRecord> tableRecords = execute(tableName, tableSpec, false, 2, statements);
        assertThat(tableRecords).hasSize(2);

        Struct after = ((Struct) tableRecords.get(0).value()).getStruct(Envelope.FieldName.AFTER);
        assertThat(after.get("ID")).isEqualTo(1);
        assertThat(after.get("STR0")).isEqualTo("STR0-1-0");
        assertThat(after.get("LOB0")).isEqualTo(null);
        assertThat(((Struct) tableRecords.get(1).value()).getStruct(Envelope.FieldName.AFTER).get("ID")).isEqualTo(2);
    }

    @Test
    @FixFor("debezium/dbz#1960")
    @Disabled(WITHOUT_INTERNAL_EVENTS)
    public void shouldUpdateEmptyWithoutInternalAndRollbackUpdateInlineAndOutOfLine() throws Exception {
        String tableName = "DBZ1960_21";
        String tableSpec = "(ID NUMERIC(9,0) PRIMARY KEY, LOB0 CLOB, LOB1 CLOB)";
        String[] statements = new String[]{
                "INSERT INTO DBZ1960_21 (ID, LOB0, LOB1) VALUES (1, NULL, NULL)",
                "UPDATE DBZ1960_21 SET LOB0 = EMPTY_CLOB(), LOB1 = EMPTY_CLOB() WHERE ID = 1",
                "SAVEPOINT s1",
                "UPDATE DBZ1960_21 SET LOB0 = RPAD('LOB0-1-', 1985, '2'), LOB1 = 'LOB1-1-2' WHERE ID = 1",
                "ROLLBACK TO SAVEPOINT s1",
                "INSERT INTO DBZ1960_21 (ID) VALUES (2)", };
        List<SourceRecord> tableRecords = execute(tableName, tableSpec, false, 3, statements);
        assertThat(tableRecords).hasSize(3);

        Struct after = ((Struct) tableRecords.get(0).value()).getStruct(Envelope.FieldName.AFTER);
        assertThat(after.get("ID")).isEqualTo(1);
        assertThat(after.get("LOB0")).isEqualTo(null);
        assertThat(after.get("LOB1")).isEqualTo(null);
        after = ((Struct) tableRecords.get(1).value()).getStruct(Envelope.FieldName.AFTER);
        assertThat(after.get("ID")).isEqualTo(1);
        assertThat(after.get("LOB0")).isEqualTo(null);
        assertThat(after.get("LOB1")).isEqualTo(null);
        assertThat(((Struct) tableRecords.get(2).value()).getStruct(Envelope.FieldName.AFTER).get("ID")).isEqualTo(2);
    }

    @Test
    @FixFor("debezium/dbz#1960")
    @SkipOnDatabaseParameter(parameterName = "max_string_size", value = "EXTENDED", matches = false, reason = "Requires max_string_size set to EXTENDED")
    @Disabled(WITHOUT_INTERNAL_EVENTS)
    public void shouldUpdateOutOfLineWithoutInternalAndRollbackUpdateInlineAndOutOfLineExt() throws Exception {
        shouldUpdateOutOfLineWithoutInternalAndRollbackUpdateInlineAndOutOfLine("VARCHAR2(8000)");
    }

    @Test
    @FixFor("debezium/dbz#1960")
    @SkipOnDatabaseParameter(parameterName = "max_string_size", value = "EXTENDED", matches = true, reason = "Fallback test for max_string_size!=EXTENDED")
    @Disabled(WITHOUT_INTERNAL_EVENTS)
    public void shouldUpdateOutOfLineWithoutInternalAndRollbackUpdateInlineAndOutOfLineLob() throws Exception {
        shouldUpdateOutOfLineWithoutInternalAndRollbackUpdateInlineAndOutOfLine("CLOB");
    }

    private void shouldUpdateOutOfLineWithoutInternalAndRollbackUpdateInlineAndOutOfLine(String extType) throws Exception {
        String tableName = "DBZ1960_22";
        String tableSpec = "(ID NUMERIC(9,0) PRIMARY KEY, LOB0 CLOB, EXT0 %s)".formatted(extType);
        String[] statements = new String[]{
                "INSERT INTO DBZ1960_22 (ID, LOB0, EXT0) VALUES (1, 'LOB0-1-0', 'EXT0-1-0')",
                "UPDATE DBZ1960_22 SET LOB0 = RPAD('LOB0-1-', 1985, '1') WHERE ID = 1",
                "SAVEPOINT s1",
                "UPDATE DBZ1960_22 SET LOB0 = 'LOB0-1-2', EXT0 = RPAD('EXT0-1-', 4000, '2') WHERE ID = 1",
                "ROLLBACK TO SAVEPOINT s1",
                "INSERT INTO DBZ1960_22 (ID) VALUES (2)", };
        List<SourceRecord> tableRecords = execute(tableName, tableSpec, false, 3, statements);
        assertThat(tableRecords).hasSize(3);

        Struct after = ((Struct) tableRecords.get(0).value()).getStruct(Envelope.FieldName.AFTER);
        assertThat(after.get("ID")).isEqualTo(1);
        assertThat(after.get("LOB0")).isEqualTo("LOB0-1-0");
        assertThat(after.get("EXT0")).isEqualTo("EXT0-1-0");
        after = ((Struct) tableRecords.get(1).value()).getStruct(Envelope.FieldName.AFTER);
        assertThat(after.get("ID")).isEqualTo(1);
        assertThat(after.get("LOB0")).isEqualTo("LOB0-1-" + "1".repeat(1978));
        assertThat(after.get("EXT0")).isEqualTo(OracleConnectorConfig.UNAVAILABLE_VALUE_PLACEHOLDER.defaultValueAsString());
        assertThat(((Struct) tableRecords.get(2).value()).getStruct(Envelope.FieldName.AFTER).get("ID")).isEqualTo(2);
    }

    @Test
    @FixFor("debezium/dbz#1960")
    @Disabled(WITHOUT_INTERNAL_EVENTS)
    public void shouldInsertOutOfLineWithoutInternalAndRollbackUpdateScalar() throws Exception {
        String tableName = "DBZ1960_23";
        String tableSpec = "(ID NUMERIC(9,0) PRIMARY KEY, STR0 VARCHAR2(50), LOB0 CLOB)";
        String[] statements = new String[]{
                "INSERT INTO DBZ1960_23 (ID, STR0, LOB0) VALUES (1, 'STR0-1-0', RPAD('LOB0-1-', 1985, '0'))",
                "SAVEPOINT s1",
                "UPDATE DBZ1960_23 SET STR0 = 'STR0-1-1' WHERE ID = 1",
                "ROLLBACK TO SAVEPOINT s1",
                "INSERT INTO DBZ1960_23 (ID) VALUES (2)", };
        List<SourceRecord> tableRecords = execute(tableName, tableSpec, false, 2, statements);
        assertThat(tableRecords).hasSize(2);

        Struct after = ((Struct) tableRecords.get(0).value()).getStruct(Envelope.FieldName.AFTER);
        assertThat(after.get("ID")).isEqualTo(1);
        assertThat(after.get("STR0")).isEqualTo("STR0-1-0");
        assertThat(after.get("LOB0")).isEqualTo("LOB0-1-" + "0".repeat(1978));
        assertThat(((Struct) tableRecords.get(1).value()).getStruct(Envelope.FieldName.AFTER).get("ID")).isEqualTo(2);
    }

    @Test
    @FixFor("debezium/dbz#1960")
    @SkipOnDatabaseParameter(parameterName = "max_string_size", value = "EXTENDED", matches = false, reason = "Requires max_string_size set to EXTENDED")
    @Disabled(WITHOUT_INTERNAL_EVENTS)
    public void shouldUpdateXmlWithoutInternalAndRollbackUpdateInlineAndOutOfLineExt() throws Exception {
        shouldUpdateXmlWithoutInternalAndRollbackUpdateInlineAndOutOfLine("VARCHAR2(8000)");
    }

    @Test
    @FixFor("debezium/dbz#1960")
    @SkipOnDatabaseParameter(parameterName = "max_string_size", value = "EXTENDED", matches = true, reason = "Fallback test for max_string_size!=EXTENDED")
    @Disabled(WITHOUT_INTERNAL_EVENTS)
    public void shouldUpdateXmlWithoutInternalAndRollbackUpdateInlineAndOutOfLineLob() throws Exception {
        shouldUpdateXmlWithoutInternalAndRollbackUpdateInlineAndOutOfLine("CLOB");
    }

    private void shouldUpdateXmlWithoutInternalAndRollbackUpdateInlineAndOutOfLine(String extType) throws Exception {
        String tableName = "DBZ1960_24";
        String tableSpec = "(ID NUMERIC(9,0) PRIMARY KEY, XML0 XMLTYPE, EXT0 %s, LOB0 CLOB)".formatted(extType);
        String[] statements = new String[]{
                "INSERT INTO DBZ1960_24 (ID, XML0, EXT0, LOB0) VALUES (1, XMLTYPE('<XML0><ID>1</ID><V>0</V></XML0>'), 'EXT0-1-0', 'LOB0-1-0')",
                "UPDATE DBZ1960_24 SET XML0 = XMLTYPE('<XML0><ID>1</ID><V>1</V></XML0>') WHERE ID = 1",
                "SAVEPOINT s1",
                "UPDATE DBZ1960_24 SET EXT0 = 'EXT0-1-2', LOB0 = RPAD('LOB0-1-', 1985, '2') WHERE ID = 1",
                "ROLLBACK TO SAVEPOINT s1",
                "INSERT INTO DBZ1960_24 (ID) VALUES (2)", };
        List<SourceRecord> tableRecords = execute(tableName, tableSpec, false, 3, statements);
        assertThat(tableRecords).hasSize(3);

        Struct after = ((Struct) tableRecords.get(0).value()).getStruct(Envelope.FieldName.AFTER);
        assertThat(after.get("ID")).isEqualTo(1);
        assertThat(after.get("XML0")).isEqualTo("<XML0><ID>1</ID><V>0</V></XML0>");
        assertThat(after.get("EXT0")).isEqualTo("EXT0-1-0");
        assertThat(after.get("LOB0")).isEqualTo("LOB0-1-0");
        after = ((Struct) tableRecords.get(1).value()).getStruct(Envelope.FieldName.AFTER);
        assertThat(after.get("ID")).isEqualTo(1);
        assertThat(after.get("XML0")).isEqualTo("<XML0><ID>1</ID><V>1</V></XML0>");
        assertThat(after.get("EXT0")).isEqualTo(OracleConnectorConfig.UNAVAILABLE_VALUE_PLACEHOLDER.defaultValueAsString());
        assertThat(after.get("LOB0")).isEqualTo(OracleConnectorConfig.UNAVAILABLE_VALUE_PLACEHOLDER.defaultValueAsString());
        assertThat(((Struct) tableRecords.get(2).value()).getStruct(Envelope.FieldName.AFTER).get("ID")).isEqualTo(2);
    }

    @Test
    @FixFor("debezium/dbz#1960")
    @SkipOnDatabaseParameter(parameterName = "max_string_size", value = "EXTENDED", matches = false, reason = "Requires max_string_size set to EXTENDED")
    @Disabled(WITHOUT_INTERNAL_EVENTS)
    public void shouldUpdateOutOfLineAndXmlWithoutInternalAndRollbackUpdateInlineAndXmlExt() throws Exception {
        shouldUpdateOutOfLineAndXmlWithoutInternalAndRollbackUpdateInlineAndXml("VARCHAR2(8000)");
    }

    @Test
    @FixFor("debezium/dbz#1960")
    @SkipOnDatabaseParameter(parameterName = "max_string_size", value = "EXTENDED", matches = true, reason = "Fallback test for max_string_size!=EXTENDED")
    @Disabled(WITHOUT_INTERNAL_EVENTS)
    public void shouldUpdateOutOfLineAndXmlWithoutInternalAndRollbackUpdateInlineAndXmlLob() throws Exception {
        shouldUpdateOutOfLineAndXmlWithoutInternalAndRollbackUpdateInlineAndXml("CLOB");
    }

    private void shouldUpdateOutOfLineAndXmlWithoutInternalAndRollbackUpdateInlineAndXml(String extType) throws Exception {
        String tableName = "DBZ1960_25";
        String tableSpec = "(ID NUMERIC(9,0) PRIMARY KEY, EXT0 %s, XML0 XMLTYPE)".formatted(extType);
        String[] statements = new String[]{
                "INSERT INTO DBZ1960_25 (ID, EXT0, XML0) VALUES (1, 'EXT0-1-0', XMLTYPE('<XML0><ID>1</ID><V>0</V></XML0>'))",
                "UPDATE DBZ1960_25 SET EXT0 = RPAD('EXT0-1-', 4000, '1'), XML0 = XMLTYPE('<XML0><ID>1</ID><V>1</V></XML0>') WHERE ID = 1",
                "SAVEPOINT s1",
                "UPDATE DBZ1960_25 SET EXT0 = 'EXT0-1-2', XML0 = XMLTYPE('<XML0><ID>1</ID><V>2</V></XML0>') WHERE ID = 1",
                "ROLLBACK TO SAVEPOINT s1",
                "INSERT INTO DBZ1960_25 (ID) VALUES (2)", };
        List<SourceRecord> tableRecords = execute(tableName, tableSpec, false, 3, statements);
        assertThat(tableRecords).hasSize(3);

        Struct after = ((Struct) tableRecords.get(0).value()).getStruct(Envelope.FieldName.AFTER);
        assertThat(after.get("ID")).isEqualTo(1);
        assertThat(after.get("EXT0")).isEqualTo("EXT0-1-0");
        assertThat(after.get("XML0")).isEqualTo("<XML0><ID>1</ID><V>0</V></XML0>");
        after = ((Struct) tableRecords.get(1).value()).getStruct(Envelope.FieldName.AFTER);
        assertThat(after.get("ID")).isEqualTo(1);
        assertThat(after.get("EXT0")).isEqualTo("EXT0-1-" + "1".repeat(3993));
        assertThat(after.get("XML0")).isEqualTo("<XML0><ID>1</ID><V>1</V></XML0>");
        assertThat(((Struct) tableRecords.get(2).value()).getStruct(Envelope.FieldName.AFTER).get("ID")).isEqualTo(2);
    }

    @Test
    @FixFor("debezium/dbz#1960")
    @Disabled(WITHOUT_INTERNAL_EVENTS)
    public void shouldRollbackLobWriteWithoutInternal() throws Exception {
        String tableName = "DBZ1960_26";
        String tableSpec = "(ID NUMERIC(9,0) PRIMARY KEY, LOB0 CLOB)";
        String[] statements = new String[]{
                "INSERT INTO DBZ1960_26 (ID, LOB0) VALUES (1, 'LOB0-1-0')",
                "SAVEPOINT s1",
                "DECLARE\n" +
                        "  loc CLOB;\n" +
                        "BEGIN\n" +
                        "  SELECT LOB0 INTO loc FROM DBZ1960_26 WHERE ID = 1 FOR UPDATE;\n" +
                        "  DBMS_LOB.WRITE(loc, 1985, 1, RPAD('LOB0-1-', 1985, '1'));\n" +
                        "END;",
                "ROLLBACK TO SAVEPOINT s1",
                "INSERT INTO DBZ1960_26(ID) VALUES (2)", };
        List<SourceRecord> tableRecords = execute(tableName, tableSpec, false, 2, statements);
        assertThat(tableRecords).hasSize(2);

        Struct after = ((Struct) tableRecords.get(0).value()).getStruct(Envelope.FieldName.AFTER);
        assertThat(after.get("ID")).isEqualTo(1);
        assertThat(after.get("LOB0")).isEqualTo("LOB0-1-0");
        assertThat(((Struct) tableRecords.get(1).value()).getStruct(Envelope.FieldName.AFTER).get("ID")).isEqualTo(2);
    }

    @Test
    @FixFor("debezium/dbz#1960")
    @Disabled(WITHOUT_INTERNAL_EVENTS)
    public void shouldRollbackLobTrimWithoutInternal() throws Exception {
        String tableName = "DBZ1960_27";
        String tableSpec = "(ID NUMERIC(9,0) PRIMARY KEY, LOB0 CLOB)";
        String[] statements = new String[]{
                "INSERT INTO DBZ1960_27 (ID, LOB0) VALUES (1, 'LOB0-1-00')",
                "SAVEPOINT s1",
                "DECLARE\n" +
                        "  loc CLOB;\n" +
                        "BEGIN\n" +
                        "  SELECT LOB0 INTO loc FROM DBZ1960_27 WHERE ID = 1 FOR UPDATE;\n" +
                        "  DBMS_LOB.TRIM(loc, 8);\n" + // DBMS_LOB.ERASE(loc, 1, 8);
                        "END;",
                "ROLLBACK TO SAVEPOINT s1",
                "INSERT INTO DBZ1960_27(ID) VALUES (2)", };
        List<SourceRecord> tableRecords = execute(tableName, tableSpec, false, 2, statements);
        assertThat(tableRecords).hasSize(2);

        Struct after = ((Struct) tableRecords.get(0).value()).getStruct(Envelope.FieldName.AFTER);
        assertThat(after.get("ID")).isEqualTo(1);
        assertThat(after.get("LOB0")).isEqualTo("LOB0-1-00");
        assertThat(((Struct) tableRecords.get(1).value()).getStruct(Envelope.FieldName.AFTER).get("ID")).isEqualTo(2);
    }

    // Rollback to savepoint - Not supported without INTERNAL: silently remove valid events because the event sequence is ambiguous

    @Test
    @FixFor("debezium/dbz#1960")
    @Disabled(WITHOUT_INTERNAL_EVENTS)
    public void shouldUpdateEmptyWithoutInternalAndRollbackUpdateScalar() throws Exception {
        String tableName = "DBZ1960_28";
        String tableSpec = "(ID NUMERIC(9,0) PRIMARY KEY, STR0 VARCHAR2(50), LOB0 CLOB)";
        String[] statements = new String[]{
                "INSERT INTO DBZ1960_28 (ID, STR0) VALUES (1, 'STR0-1-0')",
                "UPDATE DBZ1960_28 SET STR0 = 'STR0-1-1', LOB0 = EMPTY_CLOB() WHERE ID = 1",
                "SAVEPOINT s1",
                "UPDATE DBZ1960_28 SET STR0 = 'STR0-1-2' WHERE ID = 1",
                "ROLLBACK TO SAVEPOINT s1",
                // Without INTERNAL the two update statements above are represented in the cache in the same sequence as the following statement:
                // "SAVEPOINT s1",
                // "UPDATE DBZ1960_28 SET STR0 = 'STR0-1-1', LOB0 = 'LOB0-1-1' WHERE ID = 1",
                // "ROLLBACK TO SAVEPOINT s1",
                "INSERT INTO DBZ1960_28(ID) VALUES (2)", };
        List<SourceRecord> tableRecords = execute(tableName, tableSpec, false, 2, statements);
        assertThat(tableRecords).hasSize(2);

        Struct after = ((Struct) tableRecords.get(0).value()).getStruct(Envelope.FieldName.AFTER);
        assertThat(after.get("ID")).isEqualTo(1);
        assertThat(after.get("STR0")).isEqualTo("STR0-1-0");
        // With INTERNAL:
        // assertThat(after.get("STR0")).isEqualTo("STR0-1-1");
        assertThat(after.get("LOB0")).isEqualTo(null);
        assertThat(((Struct) tableRecords.get(1).value()).getStruct(Envelope.FieldName.AFTER).get("ID")).isEqualTo(2);
    }

    @Test
    @FixFor("debezium/dbz#1960")
    @SkipOnDatabaseParameter(parameterName = "max_string_size", value = "EXTENDED", matches = false, reason = "Requires max_string_size set to EXTENDED")
    @Disabled(WITHOUT_INTERNAL_EVENTS)
    public void shouldUpdateOutOfLineWithoutInternalAndRollbackUpdateScalarExt() throws Exception {
        shouldUpdateOutOfLineWithoutInternalAndRollbackUpdateScalar("VARCHAR2(8000)");
    }

    @Test
    @FixFor("debezium/dbz#1960")
    @SkipOnDatabaseParameter(parameterName = "max_string_size", value = "EXTENDED", matches = true, reason = "Fallback test for max_string_size!=EXTENDED")
    @Disabled(WITHOUT_INTERNAL_EVENTS)
    public void shouldUpdateOutOfLineWithoutInternalAndRollbackUpdateScalarLob() throws Exception {
        shouldUpdateOutOfLineWithoutInternalAndRollbackUpdateScalar("CLOB");
    }

    private void shouldUpdateOutOfLineWithoutInternalAndRollbackUpdateScalar(String extType) throws Exception {
        String tableName = "DBZ1960_29";
        String tableSpec = "(ID NUMERIC(9,0) PRIMARY KEY, STR0 VARCHAR2(50), LOB0 CLOB, EXT0 %s)".formatted(extType);
        String[] statements = new String[]{
                "INSERT INTO DBZ1960_29 (ID, STR0, LOB0) VALUES (1, 'STR0-1-0', EMPTY_CLOB())",
                "UPDATE DBZ1960_29 SET EXT0 = RPAD('EXT0-1-', 4000, '1') WHERE ID = 1",
                "SAVEPOINT s1",
                "UPDATE DBZ1960_29 SET STR0 = 'STR0-1-2' WHERE ID = 1",
                "ROLLBACK TO SAVEPOINT s1",
                // Without INTERNAL the two update statements above are represented in the cache in the same sequence as the following statement:
                // "SAVEPOINT s1",
                // "UPDATE DBZ1960_29 SET LOB0 = 'LOB0-1-1', EXT0 = RPAD('EXT0-1-', 4000, '1') WHERE ID = 1",
                // "ROLLBACK TO SAVEPOINT s1",
                "INSERT INTO DBZ1960_29(ID) VALUES (2)", };
        List<SourceRecord> tableRecords = execute(tableName, tableSpec, false, 2, statements);
        assertThat(tableRecords).hasSize(2);

        Struct after = ((Struct) tableRecords.get(0).value()).getStruct(Envelope.FieldName.AFTER);
        assertThat(after.get("ID")).isEqualTo(1);
        assertThat(after.get("STR0")).isEqualTo("STR0-1-0");
        assertThat(after.get("LOB0")).isEqualTo(null);
        assertThat(after.get("EXT0")).isEqualTo(null);
        // With INTERNAL:
        // assertThat(after.get("EXT0")).isEqualTo("EXT0-1-" + "1".repeat(3993));
        assertThat(((Struct) tableRecords.get(1).value()).getStruct(Envelope.FieldName.AFTER).get("ID")).isEqualTo(2);
    }

    @Test
    @FixFor("debezium/dbz#1960")
    @Disabled(WITHOUT_INTERNAL_EVENTS)
    public void shouldUpdateEmptyWithoutInternalAndRollbackUpdateInlineAndXml() throws Exception {
        String tableName = "DBZ1960_30";
        String tableSpec = "(ID NUMERIC(9,0) PRIMARY KEY, STR0 VARCHAR2(50), LOB0 CLOB, XML0 XMLTYPE)";
        String[] statements = new String[]{
                "INSERT INTO DBZ1960_30 (ID, STR0, XML0) VALUES (1, 'STR0-1-0', XMLTYPE('<XML0><ID>1</ID><V>0</V></XML0>'))",
                "UPDATE DBZ1960_30 SET STR0 = 'STR0-1-1', LOB0 = EMPTY_CLOB() WHERE ID = 1",
                "SAVEPOINT s1",
                "UPDATE DBZ1960_30 SET LOB0 = 'LOB0-1-2', XML0 = XMLTYPE('<XML0><ID>1</ID><V>2</V></XML0>') WHERE ID = 1",
                "ROLLBACK TO SAVEPOINT s1",
                // Without INTERNAL the two update statements above are represented in the cache in the same sequence as the following statement:
                // "SAVEPOINT s1",
                // "UPDATE DBZ1960_30 SET STR0 = 'STR0-1-1', LOB0 = 'LOB0-1-1', XML0 = XMLTYPE('<XML0><ID>1</ID><V>1</V></XML0>') WHERE ID = 1",
                // "ROLLBACK TO SAVEPOINT s1",
                "INSERT INTO DBZ1960_30(ID) VALUES (2)", };
        List<SourceRecord> tableRecords = execute(tableName, tableSpec, false, 2, statements);
        assertThat(tableRecords).hasSize(2);

        Struct after = ((Struct) tableRecords.get(0).value()).getStruct(Envelope.FieldName.AFTER);
        assertThat(after.get("ID")).isEqualTo(1);
        assertThat(after.get("STR0")).isEqualTo("STR0-1-0");
        // With INTERNAL:
        // assertThat(after.get("STR0")).isEqualTo("STR0-1-1");
        assertThat(after.get("LOB0")).isEqualTo(null);
        assertThat(after.get("XML0")).isEqualTo("<XML0><ID>1</ID><V>0</V></XML0>");
        assertThat(((Struct) tableRecords.get(1).value()).getStruct(Envelope.FieldName.AFTER).get("ID")).isEqualTo(2);
    }

    @Test
    @FixFor("debezium/dbz#1960")
    @Disabled(WITHOUT_INTERNAL_EVENTS)
    public void shouldUpdateXmlWithoutInternalAndRollbackUpdateInlineAndXml() throws Exception {
        String tableName = "DBZ1960_31";
        String tableSpec = "(ID NUMERIC(9,0) PRIMARY KEY, XML0 XMLTYPE, XML1 XMLTYPE, LOB0 CLOB)";
        String[] statements = new String[]{
                "INSERT INTO DBZ1960_31 (ID, XML0, XML1, LOB0) VALUES (1, XMLTYPE('<XML0><ID>1</ID><V>0</V></XML0>'), XMLTYPE('<XML1><ID>1</ID><V>0</V></XML1>'), 'LOB0-1-0')",
                "UPDATE DBZ1960_31 SET XML0 = XMLTYPE('<XML0><ID>1</ID><V>1</V></XML0>') WHERE ID = 1",
                "SAVEPOINT s1",
                "UPDATE DBZ1960_31 SET XML1 = XMLTYPE('<XML1><ID>1</ID><V>2</V></XML1>'), LOB0 = 'LOB0-1-2' WHERE ID = 1",
                "ROLLBACK TO SAVEPOINT s1",
                // Without INTERNAL the two update statements above are represented in the cache in the same sequence as the following statement:
                // "SAVEPOINT s1",
                // "UPDATE DBZ1960_31 SET XML0 = XMLTYPE('<XML0><ID>1</ID><V>1</V></XML0>'), XML1 = XMLTYPE('<XML1><ID>1</ID><V>1</V></XML1>'), LOB0 = 'LOB0-1-1' WHERE ID = 1",
                // "ROLLBACK TO SAVEPOINT s1",
                "INSERT INTO DBZ1960_31(ID) VALUES (2)", };
        List<SourceRecord> tableRecords = execute(tableName, tableSpec, false, 2, statements);
        assertThat(tableRecords).hasSize(2);

        Struct after = ((Struct) tableRecords.get(0).value()).getStruct(Envelope.FieldName.AFTER);
        assertThat(after.get("ID")).isEqualTo(1);
        assertThat(after.get("XML0")).isEqualTo("<XML0><ID>1</ID><V>0</V></XML0>");
        // With INTERNAL:
        // assertThat(after.get("XML0")).isEqualTo("<XML0><ID>1</ID><V>1</V></XML0>");
        assertThat(after.get("XML1")).isEqualTo("<XML1><ID>1</ID><V>0</V></XML1>");
        assertThat(after.get("LOB0")).isEqualTo("LOB0-1-0");
        assertThat(((Struct) tableRecords.get(1).value()).getStruct(Envelope.FieldName.AFTER).get("ID")).isEqualTo(2);
    }

    // Rollback to savepoint - Requires log.mining.include.internal.events=true when lob.enabled=false

    @Test
    @FixFor("debezium/dbz#2666")
    public void shouldRollbackUpdateOutOfLineWithLobDisabled() throws Exception {
        String tableName = "DBZ2666_1";
        String tableSpec = "(ID NUMERIC(9,0) PRIMARY KEY, LOB0 CLOB)";
        String[] statements = new String[]{
                "INSERT INTO DBZ2666_1 (ID, LOB0) VALUES (1, 'LOB0-1-0')",
                "SAVEPOINT s1",
                "UPDATE DBZ2666_1 SET LOB0 = RPAD('LOB0-1-', 1985, '0') WHERE ID = 1",
                "ROLLBACK TO SAVEPOINT s1",
                "INSERT INTO DBZ2666_1 (ID) VALUES (2)", };
        List<SourceRecord> tableRecords = execute(tableName, tableSpec, false, true, 3, statements);
        assertThat(tableRecords).hasSize(3);

        Struct insertAfter = ((Struct) tableRecords.get(0).value()).getStruct(Envelope.FieldName.AFTER);
        assertThat(insertAfter.get("ID")).isEqualTo(1);
        assertThat(insertAfter.get("LOB0")).isEqualTo(null);
        Struct updateAfter = ((Struct) tableRecords.get(1).value()).getStruct(Envelope.FieldName.AFTER);
        assertThat(updateAfter.get("ID")).isEqualTo(1);
        assertThat(updateAfter.get("LOB0")).isEqualTo("LOB0-1-0");
        assertThat(((Struct) tableRecords.get(2).value()).getStruct(Envelope.FieldName.AFTER).get("ID")).isEqualTo(2);
    }

    @Test
    @FixFor("debezium/dbz#2666")
    public void shouldUpdateEmptyAndRollbackUpdateOutOfLineWithLobDisabled() throws Exception {
        String tableName = "DBZ2666_2";
        String tableSpec = "(ID NUMERIC(9,0) PRIMARY KEY, LOB0 CLOB)";
        String[] statements = new String[]{
                "INSERT INTO DBZ2666_2 (ID, LOB0) VALUES (1, NULL)",
                "UPDATE DBZ2666_2 SET LOB0 = EMPTY_CLOB() WHERE ID = 1",
                "SAVEPOINT s1",
                "UPDATE DBZ2666_2 SET LOB0 = RPAD('LOB0-1-', 1985, '2') WHERE ID = 1",
                "ROLLBACK TO SAVEPOINT s1",
                "INSERT INTO DBZ2666_2 (ID) VALUES (2)", };
        List<SourceRecord> tableRecords = execute(tableName, tableSpec, false, true, 4, statements);
        assertThat(tableRecords).hasSize(4);

        for (int i = 0; i < 3; i++) {
            Struct after = ((Struct) tableRecords.get(i).value()).getStruct(Envelope.FieldName.AFTER);
            assertThat(after.get("ID")).isEqualTo(1);
            assertThat(after.get("LOB0")).isEqualTo(null);
        }
        assertThat(((Struct) tableRecords.get(3).value()).getStruct(Envelope.FieldName.AFTER).get("ID")).isEqualTo(2);
    }

    @Test
    @FixFor("debezium/dbz#2666")
    public void shouldUpdateEmptyAndRollbackUpdateInlineAndOutOfLineWithLobDisabled() throws Exception {
        String tableName = "DBZ2666_3";
        String tableSpec = "(ID NUMERIC(9,0) PRIMARY KEY, LOB0 CLOB, LOB1 CLOB)";
        String[] statements = new String[]{
                "INSERT INTO DBZ2666_3 (ID, LOB0, LOB1) VALUES (1, NULL, NULL)",
                "UPDATE DBZ2666_3 SET LOB0 = EMPTY_CLOB(), LOB1 = EMPTY_CLOB() WHERE ID = 1",
                "SAVEPOINT s1",
                "UPDATE DBZ2666_3 SET LOB0 = RPAD('LOB0-1-', 1985, '2'), LOB1 = 'LOB1-1-2' WHERE ID = 1",
                "ROLLBACK TO SAVEPOINT s1",
                "INSERT INTO DBZ2666_3 (ID) VALUES (2)", };
        List<SourceRecord> tableRecords = execute(tableName, tableSpec, false, true, 4, statements);
        assertThat(tableRecords).hasSize(4);

        for (int i = 0; i < 3; i++) {
            Struct after = ((Struct) tableRecords.get(i).value()).getStruct(Envelope.FieldName.AFTER);
            assertThat(after.get("ID")).isEqualTo(1);
            assertThat(after.get("LOB0")).isEqualTo(null);
            assertThat(after.get("LOB1")).isEqualTo(null);
        }
        assertThat(((Struct) tableRecords.get(3).value()).getStruct(Envelope.FieldName.AFTER).get("ID")).isEqualTo(2);
    }

    @Test
    @FixFor("debezium/dbz#2666")
    public void shouldRollbackUpdateScalarAndLobWriteWithLobDisabled() throws Exception {
        String tableName = "DBZ2666_4";
        String tableSpec = "(ID NUMERIC(9,0) PRIMARY KEY, VAL VARCHAR2(20), LOB0 CLOB)";
        String[] statements = new String[]{
                "INSERT INTO DBZ2666_4 (ID, VAL, LOB0) VALUES (1, 'a', 'LOB0-1-0')",
                "SAVEPOINT s1",
                "UPDATE DBZ2666_4 SET VAL = 'b' WHERE ID = 1",
                "DECLARE\n" +
                        "  loc CLOB;\n" +
                        "BEGIN\n" +
                        "  SELECT LOB0 INTO loc FROM DBZ2666_4 WHERE ID = 1 FOR UPDATE;\n" +
                        "  DBMS_LOB.WRITE(loc, 1985, 1, RPAD('LOB0-1-', 1985, '1'));\n" +
                        "END;",
                "ROLLBACK TO SAVEPOINT s1",
                "INSERT INTO DBZ2666_4 (ID, VAL) VALUES (2, 'c')", };
        List<SourceRecord> tableRecords = execute(tableName, tableSpec, false, true, 3, statements);
        assertThat(tableRecords).hasSize(3);

        for (int i = 0; i < 2; i++) {
            Struct after = ((Struct) tableRecords.get(i).value()).getStruct(Envelope.FieldName.AFTER);
            assertThat(after.get("ID")).isEqualTo(1);
            assertThat(after.get("VAL")).isEqualTo("a");
        }
        assertThat(((Struct) tableRecords.get(1).value()).getStruct(Envelope.FieldName.AFTER).get("LOB0")).isEqualTo("LOB0-1-0");
        Struct insertAfter = ((Struct) tableRecords.get(2).value()).getStruct(Envelope.FieldName.AFTER);
        assertThat(insertAfter.get("ID")).isEqualTo(2);
        assertThat(insertAfter.get("VAL")).isEqualTo("c");
    }

    @Test
    @FixFor("debezium/dbz#2666")
    public void shouldRollbackInsertAndLobWriteWithLobDisabled() throws Exception {
        String tableName = "DBZ2666_5";
        String tableSpec = "(ID NUMERIC(9,0) PRIMARY KEY, LOB0 CLOB)";
        String[] statements = new String[]{
                "INSERT INTO DBZ2666_5 (ID, LOB0) VALUES (1, 'LOB0-1-0')",
                "SAVEPOINT s1",
                "INSERT INTO DBZ2666_5 (ID, LOB0) VALUES (2, 'LOB0-2-0')",
                "DECLARE\n" +
                        "  loc CLOB;\n" +
                        "BEGIN\n" +
                        "  SELECT LOB0 INTO loc FROM DBZ2666_5 WHERE ID = 2 FOR UPDATE;\n" +
                        "  DBMS_LOB.WRITE(loc, 1985, 1, RPAD('LOB0-2-', 1985, '1'));\n" +
                        "END;",
                "ROLLBACK TO SAVEPOINT s1",
                "INSERT INTO DBZ2666_5 (ID) VALUES (3)", };
        List<SourceRecord> tableRecords = execute(tableName, tableSpec, false, true, 3, statements);
        assertThat(tableRecords).hasSize(3);

        Struct insertAfter = ((Struct) tableRecords.get(0).value()).getStruct(Envelope.FieldName.AFTER);
        assertThat(insertAfter.get("ID")).isEqualTo(1);
        assertThat(insertAfter.get("LOB0")).isEqualTo(null);
        Struct updateAfter = ((Struct) tableRecords.get(1).value()).getStruct(Envelope.FieldName.AFTER);
        assertThat(updateAfter.get("ID")).isEqualTo(1);
        assertThat(updateAfter.get("LOB0")).isEqualTo("LOB0-1-0");
        assertThat(((Struct) tableRecords.get(2).value()).getStruct(Envelope.FieldName.AFTER).get("ID")).isEqualTo(3);
    }

    @Test
    @FixFor("debezium/dbz#2666")
    public void shouldUpdateOutOfLineAndXmlAndRollbackLobWriteWithLobDisabled() throws Exception {
        String tableName = "DBZ2666_8";
        String tableSpec = "(ID NUMERIC(9,0) PRIMARY KEY, VAL VARCHAR2(20), LOB0 CLOB, XML0 XMLTYPE)";
        String[] statements = new String[]{
                "INSERT INTO DBZ2666_8 (ID, VAL, LOB0, XML0) VALUES (1, 'a', 'LOB0-1-0', XMLTYPE('<XML0><ID>1</ID><V>0</V></XML0>'))",
                "UPDATE DBZ2666_8 SET VAL = 'b', LOB0 = RPAD('LOB0-1-', 1985, '1'), XML0 = XMLTYPE('<XML0><ID>1</ID><V>1</V></XML0>') WHERE ID = 1",
                "SAVEPOINT s1",
                "DECLARE\n" +
                        "  loc CLOB;\n" +
                        "BEGIN\n" +
                        "  SELECT LOB0 INTO loc FROM DBZ2666_8 WHERE ID = 1 FOR UPDATE;\n" +
                        "  DBMS_LOB.WRITE(loc, 1985, 1, RPAD('LOB0-1-', 1985, '2'));\n" +
                        "END;",
                "ROLLBACK TO SAVEPOINT s1",
                "INSERT INTO DBZ2666_8 (ID, VAL) VALUES (2, 'c')", };
        List<SourceRecord> tableRecords = execute(tableName, tableSpec, false, true, 5, statements);
        assertThat(tableRecords).hasSize(5);

        String[] ops = new String[]{ "c", "u", "u", "c", "u" };
        int[] ids = new int[]{ 1, 1, 1, 2, 2 };
        String[] vals = new String[]{ "a", "a", "b", "c", "c" };
        String unavailable = "__debezium_unavailable_value";
        String[] lobs = new String[]{ null, "LOB0-1-0", unavailable, null, null };
        String[] xmls = new String[]{ null, unavailable, unavailable, null, unavailable };
        for (int i = 0; i < 5; i++) {
            Struct value = (Struct) tableRecords.get(i).value();
            assertThat(value.get(Envelope.FieldName.OPERATION)).isEqualTo(ops[i]);
            Struct after = value.getStruct(Envelope.FieldName.AFTER);
            assertThat(after.get("ID")).isEqualTo(ids[i]);
            assertThat(after.get("VAL")).isEqualTo(vals[i]);
            assertThat(after.get("LOB0")).isEqualTo(lobs[i]);
            assertThat(after.get("XML0")).isEqualTo(xmls[i]);
        }
    }

    @Test
    @FixFor("debezium/dbz#2785")
    public void shouldRollbackInsertsIntoHeapIndexOrganizedAndLobTables() throws Exception {
        SourceRecords records = executeWithIndexOrganizedTable(2, new String[]{
                "INSERT INTO DBZ2785_HEAP VALUES (90, 'keep')",
                "SAVEPOINT s1",
                "INSERT INTO DBZ2785_HEAP VALUES (2, 'undone')",
                "INSERT INTO DBZ2785_IOT VALUES (2, 'undone')",
                "INSERT INTO DBZ2785_LOB VALUES (2, 'undone', EMPTY_CLOB())",
                "UPDATE DBZ2785_LOB SET VAL = 'upd' WHERE ID = 2",
                "ROLLBACK TO SAVEPOINT s1",
                "INSERT INTO DBZ2785_HEAP VALUES (91, 'keep')", });
        assertThat(records.recordsForTopic("server1.DEBEZIUM.DBZ2785_HEAP").stream()
                .map(record -> ((Struct) record.value()).getStruct(Envelope.FieldName.AFTER).get("ID")).toList()).containsExactly(90, 91);
        assertThat(records.recordsForTopic("server1.DEBEZIUM.DBZ2785_IOT")).isNull();
        assertThat(records.recordsForTopic("server1.DEBEZIUM.DBZ2785_LOB")).isNull();
    }

    @Test
    @FixFor("debezium/dbz#2785")
    public void shouldRollbackInsertIntoIndexOrganizedTable() throws Exception {
        SourceRecords records = executeWithIndexOrganizedTable(2, new String[]{
                "INSERT INTO DBZ2785_IOT VALUES (1, 'keep')",
                "SAVEPOINT s1",
                "INSERT INTO DBZ2785_IOT VALUES (2, 'undone')",
                "ROLLBACK TO SAVEPOINT s1",
                "INSERT INTO DBZ2785_HEAP VALUES (91, 'keep')", });
        assertThat(records.recordsForTopic("server1.DEBEZIUM.DBZ2785_HEAP").stream()
                .map(record -> ((Struct) record.value()).getStruct(Envelope.FieldName.AFTER).get("ID")).toList()).containsExactly(91);
        assertThat(records.recordsForTopic("server1.DEBEZIUM.DBZ2785_IOT").stream().map(record -> ((Struct) record.value()).getStruct(Envelope.FieldName.AFTER).get("ID"))
                .toList()).containsExactly(1);
    }

    @Test
    @FixFor("debezium/dbz#2785")
    public void shouldRollbackDeleteAndInsertOnIndexOrganizedTable() throws Exception {
        SourceRecords records = executeWithIndexOrganizedTable(3, new String[]{
                "INSERT INTO DBZ2785_IOT VALUES (1, 'keep')",
                "INSERT INTO DBZ2785_IOT VALUES (3, 'keep')",
                "SAVEPOINT s1",
                "DELETE FROM DBZ2785_IOT WHERE ID = 1",
                "INSERT INTO DBZ2785_IOT VALUES (2, 'undone')",
                "ROLLBACK TO SAVEPOINT s1",
                "INSERT INTO DBZ2785_HEAP VALUES (91, 'keep')", });
        assertThat(records.recordsForTopic("server1.DEBEZIUM.DBZ2785_HEAP").stream()
                .map(record -> ((Struct) record.value()).getStruct(Envelope.FieldName.AFTER).get("ID")).toList()).containsExactly(91);
        assertThat(records.recordsForTopic("server1.DEBEZIUM.DBZ2785_IOT").stream().map(record -> ((Struct) record.value()).getStruct(Envelope.FieldName.AFTER).get("ID"))
                .toList()).containsExactly(1, 3);
    }

    @Test
    @FixFor("debezium/dbz#2785")
    public void shouldRollbackUpdateOnIndexOrganizedTableWithHeapInsert() throws Exception {
        SourceRecords records = executeWithIndexOrganizedTable(2, new String[]{
                "INSERT INTO DBZ2785_IOT VALUES (1, 'keep')",
                "SAVEPOINT s1",
                "INSERT INTO DBZ2785_HEAP VALUES (2, 'undone')",
                "UPDATE DBZ2785_IOT SET VAL = 'undone' WHERE ID = 1",
                "ROLLBACK TO SAVEPOINT s1",
                "INSERT INTO DBZ2785_HEAP VALUES (91, 'keep')", });
        assertThat(records.recordsForTopic("server1.DEBEZIUM.DBZ2785_HEAP").stream()
                .map(record -> ((Struct) record.value()).getStruct(Envelope.FieldName.AFTER).get("ID")).toList()).containsExactly(91);
        assertThat(records.recordsForTopic("server1.DEBEZIUM.DBZ2785_IOT").stream().map(record -> ((Struct) record.value()).getStruct(Envelope.FieldName.AFTER).get("ID"))
                .toList()).containsExactly(1);
    }

    @Test
    @FixFor("debezium/dbz#2785")
    public void shouldRollbackUpdateOnIndexOrganizedTableBetweenNestedSavepoints() throws Exception {
        SourceRecords records = executeWithIndexOrganizedTable(2, new String[]{
                "INSERT INTO DBZ2785_IOT VALUES (1, 'keep')",
                "SAVEPOINT s1",
                "INSERT INTO DBZ2785_HEAP VALUES (2, 'undone')",
                "SAVEPOINT s2",
                "INSERT INTO DBZ2785_HEAP VALUES (3, 'undone')",
                "ROLLBACK TO SAVEPOINT s2",
                "UPDATE DBZ2785_IOT SET VAL = 'undone' WHERE ID = 1",
                "ROLLBACK TO SAVEPOINT s1",
                "INSERT INTO DBZ2785_HEAP VALUES (91, 'keep')", });
        assertThat(records.recordsForTopic("server1.DEBEZIUM.DBZ2785_HEAP").stream()
                .map(record -> ((Struct) record.value()).getStruct(Envelope.FieldName.AFTER).get("ID")).toList()).containsExactly(91);
        assertThat(records.recordsForTopic("server1.DEBEZIUM.DBZ2785_IOT").stream().map(record -> ((Struct) record.value()).getStruct(Envelope.FieldName.AFTER).get("ID"))
                .toList()).containsExactly(1);
    }

    /**
     * Runs the statements in one transaction against a heap table {@code DBZ2785_HEAP}, an index-organized table
     * {@code DBZ2785_IOT} and a heap table with a CLOB column {@code DBZ2785_LOB}, with LOB columns not mined.
     */
    private SourceRecords executeWithIndexOrganizedTable(int numRecords, String[] statements) throws Exception {
        final String[] tableNames = { "DBZ2785_HEAP", "DBZ2785_IOT", "DBZ2785_LOB" };
        for (String tableName : tableNames) {
            TestHelper.dropTable(connection, tableName);
        }
        try {
            connection.execute("CREATE TABLE DBZ2785_HEAP (ID NUMBER(9,0) PRIMARY KEY, VAL VARCHAR2(20))");
            connection.execute("CREATE TABLE DBZ2785_IOT (ID NUMBER(9,0) PRIMARY KEY, VAL VARCHAR2(20)) ORGANIZATION INDEX");
            connection.execute("CREATE TABLE DBZ2785_LOB (ID NUMBER(9,0) PRIMARY KEY, VAL VARCHAR2(20), DSCR CLOB)");
            for (String tableName : tableNames) {
                TestHelper.streamTable(connection, tableName);
            }

            Configuration config = getBufferImplementationConfig()
                    .with(OracleConnectorConfig.TABLE_INCLUDE_LIST, "DEBEZIUM\\.DBZ2785_.*")
                    .with(OracleConnectorConfig.LOB_ENABLED, "false")
                    .build();

            start(OracleConnector.class, config);
            assertConnectorIsRunning();

            waitForStreamingRunning(TestHelper.CONNECTOR_NAME, TestHelper.SERVER_NAME);

            connection.execute(statements);

            SourceRecords records = consumeRecordsByTopic(numRecords);
            assertNoRecordsToConsume();
            return records;
        }
        finally {
            for (String tableName : tableNames) {
                TestHelper.dropTable(connection, tableName);
            }
        }
    }

    // Changes undone by a rollback to a savepoint or by a failed statement, on rows that span more than one block.
    // The row pieces of such a row are changed separately; LogMiner reports the undo of a change to a piece other than
    // the first one as an UNSUPPORTED row with the rollback flag.

    private static final String WIDE_ROW_TABLE_SPEC = "(ID NUMERIC(9,0) PRIMARY KEY, A VARCHAR2(4000), B VARCHAR2(4000), C VARCHAR2(4000))";

    private static String wideRows(String tableName, String ids) {
        // The three values of 3000 characters do not fit in a block of 8 KB
        return "INSERT INTO " + tableName + " SELECT column_value, RPAD('a', 3000, 'a'), RPAD('b', 3000, 'b'), RPAD('c', 3000, 'c') "
                + "FROM TABLE(sys.odcinumberlist(" + ids + "))";
    }

    @Test
    @FixFor("debezium/dbz#3359")
    public void shouldNotEmitUpdateUndoneByRollbackToSavepointOnSecondRowPiece() throws Exception {
        final String table = "DBZ_RB_PIECE";
        assertThat(executeAndDescribe(table, WIDE_ROW_TABLE_SPEC, new String[]{ wideRows(table, "1, 22") }, 2, () -> {
            connection.executeWithoutCommitting(
                    "UPDATE " + table + " SET A = 'before' WHERE ID = 1",
                    "SAVEPOINT s1",
                    "UPDATE " + table + " SET B = 'X', C = 'Y' WHERE ID = 22",
                    "ROLLBACK TO SAVEPOINT s1",
                    "UPDATE " + table + " SET A = 'after' WHERE ID = 1");
        })).containsExactly("1 A=before B=* C=*", "1 A=after B=* C=*");
    }

    @Test
    @FixFor("debezium/dbz#3359")
    public void shouldNotEmitUpdateWhenOnlyChangeIsUndoneByRollbackToSavepoint() throws Exception {
        final String table = "DBZ_RB_ONLY";
        assertThat(executeAndDescribe(table, WIDE_ROW_TABLE_SPEC, new String[]{ wideRows(table, "1, 22") }, 1, () -> {
            connection.executeWithoutCommitting(
                    "SAVEPOINT s1",
                    "UPDATE " + table + " SET B = 'X', C = 'Y' WHERE ID = 22",
                    "ROLLBACK TO SAVEPOINT s1",
                    "UPDATE " + table + " SET A = 'after' WHERE ID = 1");
        })).containsExactly("1 A=after B=* C=*");
    }

    @Test
    @FixFor("debezium/dbz#3359")
    public void shouldNotEmitSeveralUpdatesOfTwoRowsUndoneByRollbackToSavepoint() throws Exception {
        final String table = "DBZ_RB_SEVERAL";
        assertThat(executeAndDescribe(table, WIDE_ROW_TABLE_SPEC, new String[]{ wideRows(table, "1, 21, 22") }, 2, () -> {
            connection.executeWithoutCommitting(
                    "UPDATE " + table + " SET A = 'before' WHERE ID = 1",
                    "SAVEPOINT s1",
                    "UPDATE " + table + " SET B = 'X1' WHERE ID = 21",
                    "UPDATE " + table + " SET B = 'X2' WHERE ID = 22",
                    "UPDATE " + table + " SET C = 'Y1' WHERE ID = 21",
                    "UPDATE " + table + " SET C = 'Y2' WHERE ID = 22",
                    "UPDATE " + table + " SET B = 'Z1', C = 'Z1' WHERE ID = 21",
                    "ROLLBACK TO SAVEPOINT s1",
                    "UPDATE " + table + " SET A = 'after' WHERE ID = 1");
        })).containsExactly("1 A=before B=* C=*", "1 A=after B=* C=*");
    }

    @Test
    @FixFor("debezium/dbz#3359")
    public void shouldNotEmitUpdatesOfRowsInMoreThanTwoBlocksUndoneByRollbackToSavepoint() throws Exception {
        final String table = "DBZ_RB_WIDE";
        final String spec = "(ID NUMERIC(9,0) PRIMARY KEY, C1 VARCHAR2(4000), C2 VARCHAR2(4000), C3 VARCHAR2(4000), C4 VARCHAR2(4000), "
                + "C5 VARCHAR2(4000), C6 VARCHAR2(4000), C7 VARCHAR2(4000), C8 VARCHAR2(4000))";
        final String insert = "INSERT INTO " + table + " VALUES (%d, RPAD('1', 3900, '1'), RPAD('2', 3900, '2'), RPAD('3', 3900, '3'), RPAD('4', 3900, '4'), "
                + "RPAD('5', 3900, '5'), RPAD('6', 3900, '6'), RPAD('7', 3900, '7'), RPAD('8', 3900, '8'))";
        assertThat(executeAndDescribe(table, spec, new String[]{ String.format(insert, 20), String.format(insert, 21) }, 1, () -> {
            connection.executeWithoutCommitting(
                    "SAVEPOINT s1",
                    "UPDATE " + table + " SET C8 = 'last' WHERE ID = 20",
                    "UPDATE " + table + " SET C5 = 'middle', C6 = 'middle' WHERE ID = 21",
                    "ROLLBACK TO SAVEPOINT s1",
                    "UPDATE " + table + " SET C1 = 'after' WHERE ID = 20");
        })).containsExactly("20 C1=after C2=* C3=* C4=* C5=* C6=* C7=* C8=*");
    }

    @Test
    @FixFor("debezium/dbz#3359")
    public void shouldNotEmitUpdatesOfPartitionedTableUndoneByRollbackToSavepoint() throws Exception {
        final String table = "DBZ_RB_PART";
        final String spec = "(ID NUMERIC(9,0) PRIMARY KEY USING INDEX GLOBAL, A VARCHAR2(4000), B VARCHAR2(4000), C VARCHAR2(4000)) "
                + "PARTITION BY RANGE (ID) (PARTITION P1 VALUES LESS THAN (100), PARTITION P2 VALUES LESS THAN (MAXVALUE))";
        assertThat(executeAndDescribe(table, spec, new String[]{ wideRows(table, "1, 20, 120") }, 1, () -> {
            connection.executeWithoutCommitting(
                    "SAVEPOINT s1",
                    "UPDATE " + table + " SET B = 'X', C = 'Y' WHERE ID = 20",
                    "UPDATE " + table + " SET B = 'X', C = 'Y' WHERE ID = 120",
                    "ROLLBACK TO SAVEPOINT s1",
                    "UPDATE " + table + " SET A = 'after' WHERE ID = 1");
        })).containsExactly("1 A=after B=* C=*");
    }

    @Test
    @FixFor("debezium/dbz#3359")
    public void shouldNotEmitUpdatesOfIndexOrganizedTableUndoneByRollbackToSavepoint() throws Exception {
        final String table = "DBZ_RB_IOT";
        final String spec = "(ID NUMERIC(9,0) PRIMARY KEY, A VARCHAR2(4000), B VARCHAR2(4000), C VARCHAR2(4000)) ORGANIZATION INDEX INCLUDING A OVERFLOW";
        assertThat(executeAndDescribe(table, spec, new String[]{ wideRows(table, "1, 20") }, 1, () -> {
            connection.executeWithoutCommitting(
                    "SAVEPOINT s1",
                    "UPDATE " + table + " SET B = 'X', C = 'Y' WHERE ID = 20",
                    "ROLLBACK TO SAVEPOINT s1",
                    "UPDATE " + table + " SET A = 'after' WHERE ID = 1");
        })).containsExactly("1 A=after B=* C=*");
    }

    /**
     * Known limitation: the row id of the unsupported row of an index-organized table points at the overflow segment, so the
     * undone change is found by table only. With another change of the table before it, the match is ambiguous, nothing is
     * removed and a warning is logged.
     */
    @Test
    @FixFor("debezium/dbz#3359")
    public void shouldKeepUpdatesOfIndexOrganizedTableWhenUndoneUpdateCannotBeMatched() throws Exception {
        final String table = "DBZ_RB_IOT2";
        final String spec = "(ID NUMERIC(9,0) PRIMARY KEY, A VARCHAR2(4000), B VARCHAR2(4000), C VARCHAR2(4000)) ORGANIZATION INDEX INCLUDING A OVERFLOW";
        assertThat(executeAndDescribe(table, spec, new String[]{ wideRows(table, "1, 20") }, 3, () -> {
            connection.executeWithoutCommitting(
                    "UPDATE " + table + " SET A = 'before' WHERE ID = 1",
                    "SAVEPOINT s1",
                    "UPDATE " + table + " SET B = 'X', C = 'Y' WHERE ID = 20",
                    "ROLLBACK TO SAVEPOINT s1",
                    "UPDATE " + table + " SET A = 'after' WHERE ID = 1");
        })).containsExactly("1 A=before B=* C=*", "20 A=* B=X C=Y", "1 A=after B=* C=*");
    }

    @Test
    @FixFor("debezium/dbz#3359")
    public void shouldNotEmitRowsOfStatementRolledBackByCheckConstraintViolation() throws Exception {
        final String table = "DBZ_RB_CHECK";
        final String spec = "(ID NUMERIC(9,0) PRIMARY KEY, A VARCHAR2(4000), B VARCHAR2(4000), C VARCHAR2(4000), CONSTRAINT DBZ_RB_CHECK_C CHECK (C <> 'BAD'))";
        assertThat(executeAndDescribe(table, spec, new String[]{ wideRows(table, "1, 100, 101, 102, 103, 104, 105, 106, 107, 108, 109, 110") }, 2, () -> {
            connection.executeWithoutCommitting("UPDATE " + table + " SET A = 'before' WHERE ID = 1");
            // The statement changes 10 rows and fails on the last one, so Oracle undoes the whole statement
            executeFailing("UPDATE " + table + " SET C = CASE WHEN ID = 110 THEN 'BAD' ELSE 'U' END WHERE ID BETWEEN 101 AND 110");
            connection.executeWithoutCommitting("UPDATE " + table + " SET A = 'after' WHERE ID = 1");
        })).containsExactly("1 A=before B=* C=*", "1 A=after B=* C=*");
    }

    @Test
    @FixFor("debezium/dbz#3359")
    public void shouldNotEmitRowsOfStatementRolledBackByCaughtPlsqlException() throws Exception {
        final String table = "DBZ_RB_PLSQL";
        assertThat(executeAndDescribe(table, WIDE_ROW_TABLE_SPEC, new String[]{ wideRows(table, "1, 21, 22, 23, 24") }, 2, () -> {
            // The inner block fails and its changes are undone, the exception is caught and the transaction goes on
            connection.executeWithoutCommitting(
                    "BEGIN UPDATE " + table + " SET B = 'kept' WHERE ID = 21; "
                            + "BEGIN UPDATE " + table + " SET C = CASE WHEN ID = 24 THEN TO_CHAR(1 / 0) ELSE 'Z' END WHERE ID IN (22, 23, 24); "
                            + "EXCEPTION WHEN ZERO_DIVIDE THEN NULL; END; END;",
                    "UPDATE " + table + " SET A = 'after' WHERE ID = 1");
        })).containsExactly("21 A=* B=kept C=*", "1 A=after B=* C=*");
    }

    @Test
    @FixFor("debezium/dbz#3359")
    public void shouldNotEmitRowsOfForallWithSaveExceptionsThatFailedForSomeRows() throws Exception {
        final String table = "DBZ_RB_FORALL";
        final String spec = "(ID NUMERIC(9,0) PRIMARY KEY, A VARCHAR2(4000), B VARCHAR2(4000), C VARCHAR2(4000), CONSTRAINT DBZ_RB_FORALL_C CHECK (C <> 'BAD'))";
        final List<String> events = executeAndDescribe(table, spec, new String[]{ wideRows(table, "1, 100, 101, 102, 103, 104, 105, 106, 107, 108, 109") }, 9, () -> {
            connection.executeWithoutCommitting("UPDATE " + table + " SET A = 'before' WHERE ID = 1");
            // Ids 102, 105 and 108 violate the constraint; Oracle undoes the update of each of them only
            connection.executeWithoutCommitting(
                    "DECLARE TYPE t IS TABLE OF NUMBER; ids t := t(); BEGIN FOR i IN 1..10 LOOP ids.EXTEND; ids(i) := 99 + i; END LOOP; "
                            + "FORALL i IN 1..10 SAVE EXCEPTIONS UPDATE " + table + " SET C = CASE WHEN MOD(ID, 3) = 0 THEN 'BAD' ELSE 'F' END WHERE ID = ids(i); "
                            + "EXCEPTION WHEN OTHERS THEN NULL; END;");
            connection.executeWithoutCommitting("UPDATE " + table + " SET A = 'after' WHERE ID = 1");
        });
        assertThat(events).hasSize(9);
        assertThat(events).doesNotContain("102 A=* B=* C=BAD", "105 A=* B=* C=BAD", "108 A=* B=* C=BAD");
        assertThat(events.subList(1, 8)).containsExactlyInAnyOrder("100 A=* B=* C=F", "101 A=* B=* C=F", "103 A=* B=* C=F", "104 A=* B=* C=F",
                "106 A=* B=* C=F", "107 A=* B=* C=F", "109 A=* B=* C=F");
    }

    @Test
    @FixFor("debezium/dbz#3359")
    public void shouldKeepHandlingUndoOfFirstRowPieceSingleBlockRowAndFullRollback() throws Exception {
        // Controls: a change of the first row piece, a row in one block and a full rollback are not affected
        final String table = "DBZ_RB_CONTROL";
        final String small = "DBZ_RB_SMALL";
        TestHelper.dropTable(connection, small);
        try {
            connection.execute("CREATE TABLE " + small + " (ID NUMERIC(9,0) PRIMARY KEY, A VARCHAR2(50), B VARCHAR2(50))");
            connection.execute("INSERT INTO " + small + " VALUES (1, 'a', 'b')");
            TestHelper.streamTable(connection, small);
            assertThat(executeAndDescribe(table, WIDE_ROW_TABLE_SPEC, new String[]{ wideRows(table, "1, 22") }, 3, () -> {
                connection.executeWithoutCommitting(
                        "UPDATE " + table + " SET A = 'before' WHERE ID = 1",
                        "SAVEPOINT s1",
                        "UPDATE " + table + " SET A = 'X', B = 'Y' WHERE ID = 22",
                        "UPDATE " + small + " SET B = 'X' WHERE ID = 1",
                        "ROLLBACK TO SAVEPOINT s1",
                        "UPDATE " + table + " SET A = 'after' WHERE ID = 1");
                connection.commit();
                connection.executeWithoutCommitting("UPDATE " + table + " SET B = 'full' WHERE ID = 22");
                connection.connection().rollback();
                connection.executeWithoutCommitting("UPDATE " + table + " SET A = 'end' WHERE ID = 1");
            })).containsExactly("1 A=before B=* C=*", "1 A=after B=* C=*", "1 A=end B=* C=*");
        }
        finally {
            TestHelper.dropTable(connection, small);
        }
    }

    @Test
    @FixFor("debezium/dbz#3359")
    public void shouldEmitUpdatesAfterFailedStatementThatIsFirstInTransaction() throws Exception {
        // Control: LogMiner returns nothing for a failed statement that starts the transaction
        final String table = "DBZ_RB_FIRST";
        final String spec = "(ID NUMERIC(9,0) PRIMARY KEY, A VARCHAR2(4000), B VARCHAR2(4000), C VARCHAR2(4000), CONSTRAINT DBZ_RB_FIRST_C CHECK (C <> 'BAD'))";
        assertThat(executeAndDescribe(table, spec, new String[]{ wideRows(table, "1, 100, 101, 102") }, 1, () -> {
            executeFailing("UPDATE " + table + " SET C = CASE WHEN ID = 102 THEN 'BAD' ELSE 'U' END WHERE ID BETWEEN 100 AND 102");
            connection.executeWithoutCommitting("UPDATE " + table + " SET A = 'after' WHERE ID = 1");
        })).containsExactly("1 A=after B=* C=*");
    }

    // The same undo with lob.enabled=true. The tables below have LOB columns, so the connector reads the events through
    // the LOB handling of the buffered adapter; in-row LOB values that are not changed are shown as the unavailable value.

    private static final String LOB_ROW_TABLE_SPEC = "(ID NUMERIC(9,0) PRIMARY KEY, C1 CLOB, V VARCHAR2(30), C2 CLOB, N1 NCLOB, B1 BLOB, B2 BLOB)";

    private static String lobRows(String tableName, String ids, boolean wide) {
        // The wide rows (1500 + 1983 characters and 965 + 1983 bytes of in-row LOBs) do not fit in a block of 8 KB
        final int n = wide ? 1500 : 10;
        final int c = wide ? 1983 : 10;
        final int b1 = wide ? 965 : 10;
        final int b2 = wide ? 1983 : 10;
        return "INSERT INTO " + tableName + " SELECT column_value, TO_CLOB(RPAD('x', " + n + ", 'x')), 'v', TO_CLOB(RPAD('x', " + c + ", 'x')), "
                + "TO_NCLOB(RPAD('n', " + n + ", 'n')), TO_BLOB(UTL_RAW.COPIES(HEXTORAW('07'), " + b1 + ")), TO_BLOB(UTL_RAW.COPIES(HEXTORAW('07'), " + b2 + ")) "
                + "FROM TABLE(sys.odcinumberlist(" + ids + "))";
    }

    private static String blob(int value, int length) {
        return "TO_BLOB(UTL_RAW.COPIES(HEXTORAW('" + String.format("%02X", value) + "'), " + length + "))";
    }

    @Test
    @FixFor("debezium/dbz#3359")
    public void shouldNotEmitUpdateUndoneByRollbackToSavepointOnSecondRowPieceWithLobEnabled() throws Exception {
        final String table = "DBZ_RB_LPIECE";
        assertThat(executeAndDescribe(table, WIDE_ROW_TABLE_SPEC, true, new String[]{ wideRows(table, "1, 21") }, 1, () -> {
            connection.executeWithoutCommitting(
                    "SAVEPOINT s1",
                    "UPDATE " + table + " SET B = 'X', C = 'Y' WHERE ID = 21",
                    "ROLLBACK TO SAVEPOINT s1",
                    "UPDATE " + table + " SET A = 'after' WHERE ID = 21");
        })).containsExactly("21 A=after B=* C=*");
    }

    @Test
    @FixFor("debezium/dbz#3359")
    public void shouldNotEmitUpdateOfSmallLobUndoneByRollbackToSavepointOnSecondRowPiece() throws Exception {
        final String table = "DBZ_RB_LSMALL";
        assertThat(executeAndDescribe(table, LOB_ROW_TABLE_SPEC, true, new String[]{ lobRows(table, "61, 62", true) }, 1, () -> {
            connection.executeWithoutCommitting(
                    "SAVEPOINT s1",
                    "UPDATE " + table + " SET B2 = " + blob(9, 100) + " WHERE ID = 61",
                    "ROLLBACK TO SAVEPOINT s1",
                    "UPDATE " + table + " SET V = 'po' WHERE ID = 61");
        })).containsExactly("61 C1=* V=po C2=* N1=* B1=bytes[28] B2=bytes[28]");
    }

    @Test
    @FixFor("debezium/dbz#3359")
    public void shouldEmitLobChangeThatStaysAndNotTheOneUndoneByRollbackToSavepoint() throws Exception {
        final String table = "DBZ_RB_LKEEP";
        assertThat(executeAndDescribe(table, LOB_ROW_TABLE_SPEC, true, new String[]{ lobRows(table, "64", true) }, 1, () -> {
            connection.executeWithoutCommitting(
                    "UPDATE " + table + " SET B2 = " + blob(9, 100) + " WHERE ID = 64",
                    "SAVEPOINT s1",
                    "UPDATE " + table + " SET B1 = " + blob(5, 100) + ", B2 = " + blob(5, 200) + " WHERE ID = 64",
                    "ROLLBACK TO SAVEPOINT s1");
        })).containsExactly("64 C1=* V=v C2=* N1=* B1=bytes[28] B2=bytes[100]");
    }

    @Test
    @FixFor("debezium/dbz#3359")
    public void shouldNotEmitUpdateOfLobOutOfRowUndoneByRollbackToSavepointOnSecondRowPiece() throws Exception {
        final String table = "DBZ_RB_LOUT";
        final String large = "TO_CLOB(RPAD('U', 4000, 'U'))" + " || TO_CLOB(RPAD('U', 4000, 'U'))".repeat(15);
        assertThat(executeAndDescribe(table, LOB_ROW_TABLE_SPEC, true, new String[]{ lobRows(table, "62, 63", true) }, 1, () -> {
            connection.executeWithoutCommitting(
                    "SAVEPOINT s1",
                    "UPDATE " + table + " SET C2 = " + large + ", B2 = " + blob(9, 100) + " WHERE ID = 62",
                    "ROLLBACK TO SAVEPOINT s1",
                    "UPDATE " + table + " SET V = 'po' WHERE ID = 62");
        })).containsExactly("62 C1=* V=po C2=* N1=* B1=bytes[28] B2=bytes[28]");
    }

    @Test
    @FixFor("debezium/dbz#3359")
    public void shouldNotEmitSeveralUpdatesOfTwoRowsUndoneByRollbackToSavepointWithLobEnabled() throws Exception {
        final String table = "DBZ_RB_LSEVERAL";
        assertThat(executeAndDescribe(table, WIDE_ROW_TABLE_SPEC, true, new String[]{ wideRows(table, "1, 22, 23") }, 3, () -> {
            connection.executeWithoutCommitting(
                    "UPDATE " + table + " SET C = 'K0' WHERE ID = 23",
                    "SAVEPOINT s1",
                    "UPDATE " + table + " SET C = 'Y1' WHERE ID = 23",
                    "UPDATE " + table + " SET C = 'Y2' WHERE ID = 23",
                    "UPDATE " + table + " SET B = 'X3' WHERE ID = 22",
                    "ROLLBACK TO SAVEPOINT s1",
                    "UPDATE " + table + " SET A = 'po3' WHERE ID = 1",
                    "UPDATE " + table + " SET C = 'K1' WHERE ID = 22");
        })).containsExactly("23 A=* B=* C=K0", "1 A=po3 B=* C=*", "22 A=* B=* C=K1");
    }

    @Test
    @FixFor("debezium/dbz#3359")
    public void shouldNotEmitLobChangesOfStatementRolledBackByFailedStatementWithLobEnabled() throws Exception {
        final String table = "DBZ_RB_LFAIL";
        assertThat(executeAndDescribe(table, LOB_ROW_TABLE_SPEC, true, new String[]{ lobRows(table, "1, 100, 101, 102, 103, 104, 105", true) }, 2, () -> {
            connection.executeWithoutCommitting("UPDATE " + table + " SET V = 'before' WHERE ID = 1");
            // The statement changes the LOB of 5 rows and fails on the last one (division by zero), so Oracle undoes the whole statement
            executeFailing("UPDATE " + table + " SET B2 = " + blob(9, 100) + " WHERE ID BETWEEN 101 AND 105 AND 1 / CASE WHEN ID = 105 THEN 0 ELSE 1 END = 1");
            connection.executeWithoutCommitting("UPDATE " + table + " SET V = 'after' WHERE ID = 1");
        })).containsExactly("1 C1=* V=before C2=* N1=* B1=bytes[28] B2=bytes[28]", "1 C1=* V=after C2=* N1=* B1=bytes[28] B2=bytes[28]");
    }

    @Test
    @FixFor("debezium/dbz#3359")
    public void shouldKeepHandlingUndoOfLobChangesOfSingleBlockRowAndFullRollbackWithLobEnabled() throws Exception {
        // Controls: a row in one block and a full rollback of a row in two blocks are not affected
        final String table = "DBZ_RB_LCONTROL";
        final String large = "TO_CLOB(RPAD('U', 4000, 'U'))" + " || TO_CLOB(RPAD('U', 4000, 'U'))".repeat(15);
        assertThat(executeAndDescribe(table, LOB_ROW_TABLE_SPEC, true, new String[]{ lobRows(table, "1", false), lobRows(table, "62", true) }, 2, () -> {
            connection.executeWithoutCommitting(
                    "SAVEPOINT s1",
                    "UPDATE " + table + " SET B2 = " + blob(9, 100) + ", C2 = " + large + " WHERE ID = 1",
                    "ROLLBACK TO SAVEPOINT s1",
                    "UPDATE " + table + " SET V = 'po' WHERE ID = 1");
            connection.commit();
            connection.executeWithoutCommitting("UPDATE " + table + " SET B2 = " + blob(9, 100) + " WHERE ID = 62");
            connection.connection().rollback();
            connection.executeWithoutCommitting("UPDATE " + table + " SET V = 'end' WHERE ID = 1");
        })).containsExactly("1 C1=* V=po C2=* N1=* B1=bytes[28] B2=bytes[28]", "1 C1=* V=end C2=* N1=* B1=bytes[28] B2=bytes[28]");
    }

    // Rows with eight columns of 3000 bytes span at least four pieces. The undone UPDATE of a piece other than the first one
    // is reported as an UNSUPPORTED row with the rollback flag.

    private static final String WIDE8_TABLE_SPEC = "(ID NUMERIC(9,0) PRIMARY KEY, C1 VARCHAR2(3000), C2 VARCHAR2(3000), C3 VARCHAR2(3000), C4 VARCHAR2(3000), "
            + "C5 VARCHAR2(3000), C6 VARCHAR2(3000), C7 VARCHAR2(3000), C8 VARCHAR2(3000))";

    private static String wide8Rows(String tableName, String ids) {
        return "INSERT INTO " + tableName + " SELECT column_value, RPAD('1', 3000, '1'), RPAD('2', 3000, '2'), RPAD('3', 3000, '3'), RPAD('4', 3000, '4'), "
                + "RPAD('5', 3000, '5'), RPAD('6', 3000, '6'), RPAD('7', 3000, '7'), RPAD('8', 3000, '8') FROM TABLE(sys.odcinumberlist(" + ids + "))";
    }

    @Test
    @FixFor("debezium/dbz#3359")
    public void shouldEmitKeptUpdateOfLastRowPieceAndNotUpdateOfOtherPiecesUndoneByRollbackToSavepoint() throws Exception {
        final String table = "DBZ_RB_WIDE8";
        assertThat(executeAndDescribe(table, WIDE8_TABLE_SPEC, new String[]{ wide8Rows(table, "1") }, 2, () -> {
            connection.executeWithoutCommitting(
                    "UPDATE " + table + " SET C8 = 'kept' WHERE ID = 1",
                    "SAVEPOINT s1",
                    "UPDATE " + table + " SET C4 = 'X', C8 = 'Y' WHERE ID = 1",
                    "ROLLBACK TO SAVEPOINT s1",
                    "UPDATE " + table + " SET C1 = 'after' WHERE ID = 1");
        })).containsExactly("1 C1=* C2=* C3=* C4=* C5=* C6=* C7=* C8=kept", "1 C1=after C2=* C3=* C4=* C5=* C6=* C7=* C8=kept");
    }

    /**
     * Known limitation: LogMiner reports a single UNSUPPORTED row with the rollback flag for two undone updates of different
     * pieces of the same row, so only one of the two updates is recognized as undone.
     */
    @Test
    @FixFor("debezium/dbz#3359")
    public void shouldEmitOneOfTwoUpdatesOfDifferentRowPiecesUndoneByOneRollbackToSavepoint() throws Exception {
        final String table = "DBZ_RB_WIDE8S7";
        assertThat(executeAndDescribe(table, WIDE8_TABLE_SPEC, new String[]{ wide8Rows(table, "1") }, 2, () -> {
            connection.executeWithoutCommitting(
                    "SAVEPOINT s1",
                    "UPDATE " + table + " SET C4 = 'X' WHERE ID = 1",
                    "UPDATE " + table + " SET C8 = 'Y' WHERE ID = 1",
                    "ROLLBACK TO SAVEPOINT s1",
                    "UPDATE " + table + " SET C1 = 'after' WHERE ID = 1");
        })).containsExactly("1 C1=* C2=* C3=* C4=X C5=* C6=* C7=* C8=*", "1 C1=after C2=* C3=* C4=* C5=* C6=* C7=* C8=*");
    }

    @Test
    @FixFor("debezium/dbz#3359")
    public void shouldNotEmitUpdatesOfTwoUndoneStatementsOfSameRowPieces() throws Exception {
        final String table = "DBZ_RB_WIDE8S8";
        assertThat(executeAndDescribe(table, WIDE8_TABLE_SPEC, new String[]{ wide8Rows(table, "2") }, 2, () -> {
            connection.executeWithoutCommitting(
                    "UPDATE " + table + " SET C8 = 'kept' WHERE ID = 2",
                    "SAVEPOINT s1",
                    "UPDATE " + table + " SET C4 = 'X', C8 = 'Y' WHERE ID = 2",
                    "UPDATE " + table + " SET C4 = 'X2', C8 = 'Y2' WHERE ID = 2",
                    "ROLLBACK TO SAVEPOINT s1",
                    "UPDATE " + table + " SET C1 = 'after' WHERE ID = 2");
        })).containsExactly("2 C1=* C2=* C3=* C4=* C5=* C6=* C7=* C8=kept", "2 C1=after C2=* C3=* C4=* C5=* C6=* C7=* C8=kept");
    }

    @Test
    @FixFor("debezium/dbz#3359")
    public void shouldNotEmitUpdateOfLobWrittenThroughLocatorUndoneByRollbackToSavepointWithLobDisabled() throws Exception {
        final String table = "DBZ_RB_LWRITE";
        assertThat(executeAndDescribe(table, LOB_ROW_TABLE_SPEC, false, new String[]{ lobRows(table, "71, 72", true) }, 1, () -> {
            connection.executeWithoutCommitting(
                    "SAVEPOINT s1",
                    "DECLARE l CLOB; BEGIN SELECT C2 INTO l FROM " + table + " WHERE ID = 71 FOR UPDATE; DBMS_LOB.WRITE(l, 3, 1, 'abc'); END;",
                    "ROLLBACK TO SAVEPOINT s1",
                    "UPDATE " + table + " SET V = 'po' WHERE ID = 71");
        })).containsExactly("71 C1=* V=po C2=* N1=* B1=bytes[28] B2=bytes[28]");
    }

    @FunctionalInterface
    private interface TransactionBody {
        void run() throws Exception;
    }

    private void executeFailing(String statement) {
        assertThatThrownBy(() -> connection.executeWithoutCommitting(statement)).isInstanceOf(SQLException.class);
    }

    /**
     * Creates the table with its initial rows, runs the body in a transaction that is committed after it, and returns
     * a description of the table's events after the initial snapshot of no data, such as {@code 1 A=after B=* C=*}.
     * The values longer than ten characters are shown as {@code *}.
     */
    private List<String> executeAndDescribe(String tableName, String tableSpec, String[] setup, int expectedRecords, TransactionBody body) throws Exception {
        return executeAndDescribe(tableName, tableSpec, false, setup, expectedRecords, body);
    }

    private List<String> executeAndDescribe(String tableName, String tableSpec, boolean lobEnabled, String[] setup, int expectedRecords, TransactionBody body)
            throws Exception {
        TestHelper.dropTable(connection, tableName);
        try {
            connection.execute("CREATE TABLE " + tableName + tableSpec);
            connection.execute(setup);
            TestHelper.streamTable(connection, tableName);

            Configuration config = getBufferImplementationConfig()
                    .with(OracleConnectorConfig.TABLE_INCLUDE_LIST, "DEBEZIUM\\.DBZ_RB_.*")
                    .with(OracleConnectorConfig.LOB_ENABLED, String.valueOf(lobEnabled))
                    .with(OracleConnectorConfig.SNAPSHOT_MODE, OracleConnectorConfig.SnapshotMode.NO_DATA)
                    .build();

            start(OracleConnector.class, config);
            assertConnectorIsRunning();
            waitForStreamingRunning(TestHelper.CONNECTOR_NAME, TestHelper.SERVER_NAME);

            body.run();
            connection.commit();

            final List<SourceRecord> records = consumeRecordsByTopic(expectedRecords).recordsForTopic("server1.DEBEZIUM." + tableName.toUpperCase());
            assertNoRecordsToConsume();

            return records.stream().map(record -> describe(((Struct) record.value()).getStruct(Envelope.FieldName.AFTER))).toList();
        }
        finally {
            // PURGE: without it the overflow table of an index-organized table (SYS_IOT_OVER_nnn) stays in USER_TABLES
            // on Oracle 19c, and TestHelper.dropAllTables() of the next test class fails with ORA-25191.
            TestHelper.dropTable(connection, tableName + " PURGE");
        }
    }

    private static String describe(Struct after) {
        final StringBuilder description = new StringBuilder(String.valueOf(after.get("ID")));
        for (org.apache.kafka.connect.data.Field field : after.schema().fields()) {
            if (!field.name().equals("ID")) {
                final Object raw = after.get(field);
                final String value = raw instanceof java.nio.ByteBuffer ? "bytes[" + ((java.nio.ByteBuffer) raw).remaining() + "]" : String.valueOf(raw);
                description.append(' ').append(field.name()).append('=').append(value.length() > 10 ? "*" : value);
            }
        }
        return description.toString();
    }

    private List<SourceRecord> execute(String tableName, String tableSpec, boolean includeInternalEvents, int numRecords, String[] statements)
            throws Exception {
        return execute(tableName, tableSpec, true, includeInternalEvents, numRecords, statements);
    }

    private List<SourceRecord> execute(String tableName, String tableSpec, boolean lobEnabled, boolean includeInternalEvents, int numRecords, String[] statements)
            throws Exception {
        TestHelper.dropTable(connection, tableName);
        try {
            connection.execute("CREATE TABLE " + tableName + tableSpec);
            TestHelper.streamTable(connection, tableName);

            Configuration config = getBufferImplementationConfig()
                    .with(OracleConnectorConfig.TABLE_INCLUDE_LIST, "DEBEZIUM\\." + tableName)
                    .with(OracleConnectorConfig.LOB_ENABLED, String.valueOf(lobEnabled))
                    .with(OracleConnectorConfig.LOG_MINING_INCLUDE_INTERNAL_EVENTS, String.valueOf(includeInternalEvents))
                    .build();

            start(OracleConnector.class, config);
            assertConnectorIsRunning();

            waitForStreamingRunning(TestHelper.CONNECTOR_NAME, TestHelper.SERVER_NAME);

            connection.execute(statements);

            return consumeRecordsByTopic(numRecords).recordsForTopic("server1.DEBEZIUM." + tableName);
        }
        finally {
            TestHelper.dropTable(connection, tableName);
        }
    }
}
