/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.buffered;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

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

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.encoder.PatternLayoutEncoder;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.ConsoleAppender;

/**
 * An abstract class for integration tests for {@link BufferedLogMinerStreamingChangeEventSource}.
 *
 * @author Chris Cranford
 */
public abstract class AbstractBufferedLogMinerStreamingChangeEventSourceIT extends AbstractAsyncEngineConnectorTest {

    private static final String WITHOUT_INTERNAL_EVENTS = "INTERNAL events are always mined, and this test asserts the known limitations "
            + "of the diagnostic mode without them, which also fails intermittently when Oracle runs a statement again (debezium/dbz#2634)";

    private static final String TRACE_LOGGER_NAME = "io.debezium.connector.oracle";

    private static ConsoleAppender<ILoggingEvent> traceAppender;

    private OracleConnection connection;

    /**
     * Logs the Oracle connector at TRACE while these tests run. The shared console appender drops events below INFO,
     * so a dedicated console appender without that filter is attached for the duration of the test class, with
     * additivity turned off so INFO events are not printed twice. The logger level is restored by
     * {@link io.debezium.junit.logging.LogInterceptorCleanupExtension} after the class.
     */
    @BeforeAll
    static void enableTraceLogging() {
        final var context = (LoggerContext) LoggerFactory.getILoggerFactory();

        final var encoder = new PatternLayoutEncoder();
        encoder.setContext(context);
        encoder.setPattern("%d{ISO8601} %-5p  %X{dbz.connectorType}|%X{dbz.connectorName}|%X{dbz.connectorContext}  %m   [%c]%n");
        encoder.start();

        final var appender = new ConsoleAppender<ILoggingEvent>();
        appender.setContext(context);
        appender.setName("ORACLE_TRACE");
        appender.setEncoder(encoder);
        appender.start();

        LogInterceptor.changeLoggerLevel(TRACE_LOGGER_NAME, Level.TRACE);
        final var logger = context.getLogger(TRACE_LOGGER_NAME);
        logger.setAdditive(false);
        logger.addAppender(appender);
        traceAppender = appender;
    }

    @AfterAll
    static void disableTraceLogging() {
        final var logger = ((LoggerContext) LoggerFactory.getILoggerFactory()).getLogger(TRACE_LOGGER_NAME);
        if (traceAppender != null) {
            logger.detachAppender(traceAppender);
            traceAppender.stop();
            traceAppender = null;
        }
        logger.setAdditive(true);
    }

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

            // [ci] dbz1960 diagnostic: capture the session statistics and SCN window around the statements
            final String sid = connection.queryAndMap("SELECT SYS_CONTEXT('USERENV','SID') FROM DUAL", rs -> rs.next() ? rs.getString(1) : null);
            final Map<String, Long> statsBefore = sessionStatistics(sid);
            final Scn startScn = currentScn();
            try {
                connection.execute(statements);

                return consumeRecordsByTopic(numRecords).recordsForTopic("server1.DEBEZIUM." + tableName);
            }
            finally {
                dumpDiagnostics(tableName, sid, statsBefore, startScn);
            }
        }
        finally {
            TestHelper.dropTable(connection, tableName);
        }
    }

    // [ci] dbz1960 diagnostic helpers: an unfiltered LogMiner read of the test transaction plus session statistic deltas

    private static final org.slf4j.Logger DIAG_LOGGER = LoggerFactory.getLogger(AbstractBufferedLogMinerStreamingChangeEventSourceIT.class);

    private static final String DIAG_COLUMNS = "SCN, RAWTOHEX(XID) AS XID, OPERATION, OPERATION_CODE, SEQUENCE#, RS_ID, SSN, CSF, ROW_ID, ROLLBACK, "
            + "SEG_OWNER, SEG_NAME, SEG_TYPE_NAME, TABLE_NAME, INFO, STATUS, RBASQN, RBABLK, RBABYTE, UBAFIL, UBABLK, UBAREC, UBASQN, "
            + "SUBSTR(SQL_REDO, 1, 160) AS SQL_REDO, SUBSTR(SQL_UNDO, 1, 160) AS SQL_UNDO";

    private static final String DIAG_HEADER = "SCN,XID,OPERATION,OPERATION_CODE,SEQUENCE#,RS_ID,SSN,CSF,ROW_ID,ROLLBACK,SEG_OWNER,SEG_NAME,SEG_TYPE_NAME,"
            + "TABLE_NAME,INFO,STATUS,RBASQN,RBABLK,RBABYTE,UBAFIL,UBABLK,UBAREC,UBASQN,SQL_REDO,SQL_UNDO";

    private static Scn currentScn() throws SQLException {
        try (OracleConnection admin = TestHelper.adminConnection(true)) {
            return admin.getCurrentScn();
        }
    }

    private static Map<String, Long> sessionStatistics(String sid) throws SQLException {
        final Map<String, Long> stats = new LinkedHashMap<>();
        if (sid == null) {
            return stats;
        }
        try (OracleConnection admin = TestHelper.adminConnection()) {
            admin.query("SELECT n.NAME, s.VALUE FROM V$SESSTAT s JOIN V$STATNAME n ON n.STATISTIC# = s.STATISTIC# WHERE s.SID = " + Long.parseLong(sid),
                    rs -> {
                        while (rs.next()) {
                            stats.put(rs.getString(1), rs.getLong(2));
                        }
                    });
        }
        return stats;
    }

    private static void dumpDiagnostics(String tableName, String sid, Map<String, Long> statsBefore, Scn startScn) {
        try {
            final Map<String, Long> statsAfter = sessionStatistics(sid);
            final StringBuilder deltas = new StringBuilder();
            for (Map.Entry<String, Long> entry : statsAfter.entrySet()) {
                final long delta = entry.getValue() - statsBefore.getOrDefault(entry.getKey(), 0L);
                if (delta != 0) {
                    deltas.append("\n  ").append(entry.getKey()).append(" = ").append(delta);
                }
            }
            DIAG_LOGGER.info("[dbz1960-lmdump] session statistics delta for table {} (sid {}):{}", tableName, sid, deltas);
        }
        catch (Exception e) {
            DIAG_LOGGER.warn("[dbz1960-lmdump] failed to read session statistics for table {}", tableName, e);
        }

        try (OracleConnection admin = TestHelper.adminConnection(true)) {
            final Scn endScn = admin.getCurrentScn();
            final List<String> files = new ArrayList<>();
            final Set<Long> sequences = new HashSet<>();
            admin.query("SELECT l.SEQUENCE#, MIN(f.MEMBER) FROM V$LOG l JOIN V$LOGFILE f ON f.GROUP# = l.GROUP# "
                    + "WHERE l.FIRST_CHANGE# <= " + endScn + " AND l.NEXT_CHANGE# > " + startScn + " GROUP BY l.SEQUENCE#",
                    rs -> {
                        while (rs.next()) {
                            sequences.add(rs.getLong(1));
                            files.add(rs.getString(2));
                        }
                    });
            admin.query("SELECT SEQUENCE#, MIN(NAME) FROM V$ARCHIVED_LOG WHERE NAME IS NOT NULL AND FIRST_CHANGE# <= " + endScn
                    + " AND NEXT_CHANGE# > " + startScn + " GROUP BY SEQUENCE#",
                    rs -> {
                        while (rs.next()) {
                            if (sequences.add(rs.getLong(1))) {
                                files.add(rs.getString(2));
                            }
                        }
                    });
            boolean first = true;
            for (String file : files) {
                admin.executeWithoutCommitting("BEGIN DBMS_LOGMNR.ADD_LOGFILE(LOGFILENAME => '" + file + "', OPTIONS => "
                        + (first ? "DBMS_LOGMNR.NEW" : "DBMS_LOGMNR.ADDFILE") + "); END;");
                first = false;
            }
            admin.executeWithoutCommitting("BEGIN DBMS_LOGMNR.START_LOGMNR(STARTSCN => " + startScn + ", ENDSCN => " + endScn
                    + ", OPTIONS => DBMS_LOGMNR.DICT_FROM_ONLINE_CATALOG); END;");
            final boolean[] restartSeen = { Boolean.getBoolean("dbz1960.force.redodump") };
            try {
                final StringBuilder csv = new StringBuilder("\n").append(DIAG_HEADER);
                admin.query("SELECT " + DIAG_COLUMNS + " FROM V$LOGMNR_CONTENTS WHERE XID IN (SELECT XID FROM V$LOGMNR_CONTENTS "
                        + "WHERE SEG_OWNER = 'DEBEZIUM' AND TABLE_NAME = '" + tableName + "')",
                        rs -> {
                            final int columns = rs.getMetaData().getColumnCount();
                            while (rs.next()) {
                                // OPERATION_CODE 118, or an INTERNAL row with ROLLBACK=1, marks a statement that Oracle rolled back and re-ran
                                final int operationCode = rs.getInt(4);
                                if (operationCode == 118 || (operationCode == 0 && rs.getInt(10) == 1)) {
                                    restartSeen[0] = true;
                                }
                                csv.append("\n");
                                for (int i = 1; i <= columns; i++) {
                                    if (i > 1) {
                                        csv.append(',');
                                    }
                                    final String value = rs.getString(i);
                                    if (value != null) {
                                        csv.append('"').append(value.replace("\"", "\"\"").replace('\n', ' ')).append('"');
                                    }
                                }
                            }
                        });
                DIAG_LOGGER.info("[dbz1960-lmdump] unfiltered LogMiner rows for table {} between SCN {} and {} from {}:{}", tableName, startScn,
                        endScn, files, csv);
            }
            finally {
                admin.executeWithoutCommitting("BEGIN DBMS_LOGMNR.END_LOGMNR(); END;");
            }
            if (restartSeen[0]) {
                dumpRedo(admin, tableName, startScn, endScn, files);
            }
        }
        catch (Exception e) {
            DIAG_LOGGER.warn("[dbz1960-lmdump] failed to dump LogMiner rows for table {}", tableName, e);
        }
    }

    /**
     * Writes a redo log dump of the SCN window to this session's trace file and logs the trace contents, so that a
     * statement restart can be examined at change-vector level on CI where the database is not reachable afterwards.
     */
    private static void dumpRedo(OracleConnection admin, String tableName, Scn startScn, Scn endScn, List<String> files) {
        try {
            for (String file : files) {
                admin.executeWithoutCommitting("ALTER SYSTEM DUMP LOGFILE '" + file + "' SCN MIN " + startScn + " SCN MAX " + endScn);
            }
            final String trace = admin.queryAndMap("SELECT VALUE FROM V$DIAG_INFO WHERE NAME = 'Default Trace File'",
                    rs -> rs.next() ? rs.getString(1) : null);
            if (trace == null) {
                DIAG_LOGGER.warn("[dbz1960-redodump] no trace file for table {}", tableName);
                return;
            }
            final String traceName = trace.substring(trace.lastIndexOf('/') + 1);
            final StringBuilder contents = new StringBuilder();
            admin.query("SELECT PAYLOAD FROM V$DIAG_TRACE_FILE_CONTENTS WHERE TRACE_FILENAME = '" + traceName + "' ORDER BY LINE_NUMBER",
                    rs -> {
                        while (rs.next()) {
                            final String line = rs.getString(1);
                            if (line != null) {
                                contents.append(line.endsWith("\n") ? line : line + "\n");
                            }
                        }
                    });
            DIAG_LOGGER.info("[dbz1960-redodump] redo dump for table {} between SCN {} and {} from {} ({}):\n{}[dbz1960-redodump] end", tableName,
                    startScn, endScn, files, trace, contents);
        }
        catch (Exception e) {
            DIAG_LOGGER.warn("[dbz1960-redodump] failed to dump redo for table {}", tableName, e);
        }
    }
}
