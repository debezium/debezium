/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer;

import static io.debezium.connector.oracle.junit.SkipWhenAdapterNameIsNot.AdapterName.ANY_LOGMINER;
import static org.assertj.core.api.Assertions.assertThat;

import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import io.debezium.config.Configuration;
import io.debezium.connector.oracle.OracleConnection;
import io.debezium.connector.oracle.OracleConnector;
import io.debezium.connector.oracle.OracleConnectorConfig;
import io.debezium.connector.oracle.junit.SkipWhenAdapterNameIsNot;
import io.debezium.connector.oracle.util.OracleMetricsHelper;
import io.debezium.connector.oracle.util.TestHelper;
import io.debezium.data.Envelope;
import io.debezium.doc.FixFor;
import io.debezium.embedded.async.AbstractAsyncEngineConnectorTest;
import io.debezium.junit.logging.LogInterceptor;

import ch.qos.logback.classic.Level;

/**
 * Integration tests for various LogMiner username include/exclude list scenarios.
 *
 * @author Chris Cranford
 */
@SkipWhenAdapterNameIsNot(value = ANY_LOGMINER, reason = "LogMiner specific")
public class UsernameFilterIT extends AbstractAsyncEngineConnectorTest {

    private static OracleConnection connection;

    @BeforeAll
    static void beforeSuperClass() throws SQLException {
        connection = TestHelper.testConnection();
    }

    @AfterAll
    static void closeConnection() throws SQLException {
        if (connection != null && connection.isConnected()) {
            connection.close();
        }
    }

    static Stream<String> lobEnabled() {
        return Stream.of("false", "true");
    }

    @ParameterizedTest
    @MethodSource("lobEnabled")
    @FixFor("DBZ-3978")
    @SkipWhenAdapterNameIsNot(value = SkipWhenAdapterNameIsNot.AdapterName.LOGMINER_BUFFERED, reason = "Buffered filters at commit time while unbuffered filters at transaction start")
    public void shouldExcludeEventsByUsernameFilter(String lobEnabled) throws Exception {
        try {
            TestHelper.dropTable(connection, "dbz3978");

            connection.execute("CREATE TABLE dbz3978 (id number(9,0), data varchar2(50), primary key (id))");
            TestHelper.streamTable(connection, "dbz3978");

            Configuration config = TestHelper.defaultConfig()
                    .with(OracleConnectorConfig.TABLE_INCLUDE_LIST, "DEBEZIUM\\.DBZ3978")
                    .with(OracleConnectorConfig.SNAPSHOT_MODE, OracleConnectorConfig.SnapshotMode.NO_DATA)
                    .with(OracleConnectorConfig.LOG_MINING_USERNAME_EXCLUDE_LIST, "DEBEZIUM")
                    .with(OracleConnectorConfig.LOB_ENABLED, lobEnabled)
                    // This test expects the filtering to occur in the connector, not the query
                    .with(OracleConnectorConfig.LOG_MINING_QUERY_FILTER_MODE, "none")
                    .build();

            start(OracleConnector.class, config);
            assertConnectorIsRunning();

            waitForStreamingRunning(TestHelper.CONNECTOR_NAME, TestHelper.SERVER_NAME);

            connection.executeWithoutCommitting("INSERT INTO debezium.dbz3978 VALUES (1, 'Test1')");
            connection.executeWithoutCommitting("INSERT INTO debezium.dbz3978 VALUES (2, 'Test2')");
            connection.execute("COMMIT");

            // all messages are filtered out
            assertThat(waitForAvailableRecords(10, TimeUnit.SECONDS)).isFalse();

            // There should be at least 2 DML events captured but ignored
            assertThat(OracleMetricsHelper.getTotalCapturedDmlCount()).isGreaterThanOrEqualTo(2L);

        }
        finally {
            TestHelper.dropTable(connection, "dbz3978");
        }
    }

    @ParameterizedTest
    @MethodSource("lobEnabled")
    @FixFor("DBZ-8884")
    public void shouldIncludeEventsByUsernameFilterTransactionSplitOverMultipleMiningSessionsNoQueryFilter(String lobEnabled) throws Exception {
        try {
            TestHelper.dropTable(connection, "dbz8884");
            TestHelper.dropTable(connection, "dbz8884b");

            connection.execute("CREATE TABLE dbz8884 (id number(9,0), data varchar2(50), primary key(id))");
            connection.execute("CREATE TABLE dbz8884b (id number(9,0), data varchar2(50), primary key(id))");

            TestHelper.streamTable(connection, "dbz8884");
            TestHelper.streamTable(connection, "dbz8884b");

            Configuration config = TestHelper.defaultConfig()
                    .with(OracleConnectorConfig.TABLE_INCLUDE_LIST, "DEBEZIUM\\.DBZ8884")
                    .with(OracleConnectorConfig.LOG_MINING_USERNAME_INCLUDE_LIST, "DEBEZIUM")
                    .with(OracleConnectorConfig.LOB_ENABLED, lobEnabled)
                    // This test expects the filtering to occur in the connector, not the query
                    .with(OracleConnectorConfig.LOG_MINING_QUERY_FILTER_MODE, "none")
                    .build();

            start(OracleConnector.class, config);
            assertConnectorIsRunning();

            waitForStreamingRunning(TestHelper.CONNECTOR_NAME, TestHelper.SERVER_NAME);

            // For this use case, its important that we have some changes that happen in the mining step
            // with the START event for tables that are not collected. This means that the first DML is
            // not matched in the same mining step as the START event.
            for (int i = 1; i <= 10; i++) {
                connection.executeWithoutCommitting(String.format(
                        "INSERT INTO dbz8884b (id,data) values (%d,'Test%d')", i, i));
                Thread.sleep(1000);
            }

            // Now add events for the captured table.
            for (int i = 1; i <= 10; i++) {
                connection.executeWithoutCommitting(String.format(
                        "INSERT INTO dbz8884 (id,data) values (%d,'Test%d')", i, i));
                Thread.sleep(1000);
            }

            connection.execute("COMMIT");

            SourceRecords sourceRecords = consumeRecordsByTopic(10);

            List<SourceRecord> records = sourceRecords.recordsForTopic(topicName("DEBEZIUM", "DBZ8884"));
            assertThat(records).hasSize(10);

            for (int i = 1; i <= 10; i++) {
                SourceRecord record = records.get(i - 1);
                assertThat(getAfter(record).get("ID")).isEqualTo(i);
                assertThat(getAfter(record).get("DATA")).isEqualTo(String.format("Test%d", i));
                assertThat(getSource(record).get("user_name")).isEqualTo("DEBEZIUM");
            }

            assertNoRecordsToConsume();
        }
        finally {
            TestHelper.dropTable(connection, "dbz8884");
        }
    }

    @ParameterizedTest
    @MethodSource("lobEnabled")
    @FixFor("DBZ-8884")
    public void shouldIncludeEventsByUsernameFilterTransactionSplitOverMultipleMiningSessionsWithQueryFilter(String lobEnabled) throws Exception {
        try {
            TestHelper.dropTable(connection, "dbz8884");
            TestHelper.dropTable(connection, "dbz8884b");

            connection.execute("CREATE TABLE dbz8884 (id number(9,0), data varchar2(50), primary key(id))");
            connection.execute("CREATE TABLE dbz8884b (id number(9,0), data varchar2(50), primary key(id))");

            TestHelper.streamTable(connection, "dbz8884");
            TestHelper.streamTable(connection, "dbz8884b");

            Configuration config = TestHelper.defaultConfig()
                    .with(OracleConnectorConfig.TABLE_INCLUDE_LIST, "DEBEZIUM\\.DBZ8884")
                    .with(OracleConnectorConfig.LOG_MINING_USERNAME_INCLUDE_LIST, "DEBEZIUM")
                    .with(OracleConnectorConfig.LOB_ENABLED, lobEnabled)
                    // This test expects the filtering to occur at the query level
                    .with(OracleConnectorConfig.LOG_MINING_QUERY_FILTER_MODE, "in")
                    .build();

            start(OracleConnector.class, config);
            assertConnectorIsRunning();

            waitForStreamingRunning(TestHelper.CONNECTOR_NAME, TestHelper.SERVER_NAME);

            // For this use case, its important that we have some changes that happen in the mining step
            // with the START event for tables that are not collected. This means that the first DML is
            // not matched in the same mining step as the START event.
            for (int i = 1; i <= 10; i++) {
                connection.executeWithoutCommitting(String.format(
                        "INSERT INTO dbz8884b (id,data) values (%d,'Test%d')", i, i));
                Thread.sleep(1000);
            }

            // Now add events for the captured table.
            for (int i = 1; i <= 10; i++) {
                connection.executeWithoutCommitting(String.format(
                        "INSERT INTO dbz8884 (id,data) values (%d,'Test%d')", i, i));
                Thread.sleep(1000);
            }

            connection.execute("COMMIT");

            SourceRecords sourceRecords = consumeRecordsByTopic(10);

            List<SourceRecord> records = sourceRecords.recordsForTopic(topicName("DEBEZIUM", "DBZ8884"));
            assertThat(records).hasSize(10);

            for (int i = 1; i <= 10; i++) {
                SourceRecord record = records.get(i - 1);
                assertThat(getAfter(record).get("ID")).isEqualTo(i);
                assertThat(getAfter(record).get("DATA")).isEqualTo(String.format("Test%d", i));
                assertThat(getSource(record).get("user_name")).isEqualTo("DEBEZIUM");
            }

            assertNoRecordsToConsume();
        }
        finally {
            TestHelper.dropTable(connection, "dbz8884");
        }
    }

    @ParameterizedTest
    @MethodSource("lobEnabled")
    @FixFor("DBZ-8884")
    public void shouldOnlyCaptureEventsForIncludedUsernames(String lobEnabled) throws Exception {
        TestHelper.dropTable(connection, "dbz8884");
        try {
            connection.execute("CREATE TABLE dbz8884 (id numeric(9,0) primary key, data varchar2(50))");
            TestHelper.streamTable(connection, "dbz8884");

            Configuration config = TestHelper.defaultConfig()
                    .with(OracleConnectorConfig.TABLE_INCLUDE_LIST, "DEBEZIUM\\.DBZ8884")
                    .with(OracleConnectorConfig.LOG_MINING_USERNAME_INCLUDE_LIST, "abc")
                    .with(OracleConnectorConfig.LOB_ENABLED, lobEnabled)
                    .build();

            start(OracleConnector.class, config);
            assertConnectorIsRunning();

            waitForStreamingRunning(TestHelper.CONNECTOR_NAME, TestHelper.SERVER_NAME);

            final LogInterceptor logInterceptor = TestHelper.getAbstractEventProcessorLogInterceptor();

            connection.execute("INSERT INTO dbz8884 (id,data) values (1,'abc')");

            Awaitility.await()
                    .atMost(Duration.ofSeconds(TestHelper.defaultMessageConsumerPollTimeout()))
                    .until(() -> logInterceptor.containsMessage("Skipped transaction with username DEBEZIUM"));

            assertNoRecordsToConsume();
        }
        finally {
            TestHelper.dropTable(connection, "dbz8884");
        }
    }

    @ParameterizedTest
    @MethodSource("lobEnabled")
    @FixFor("DBZ-8884")
    public void shouldThrowConfigurationExceptionWhenUsernameIncludeExcludeBothSpecified(String lobEnabled) throws Exception {
        TestHelper.dropTable(connection, "dbz8884");
        try {
            connection.execute("CREATE TABLE dbz8884 (id numeric(9,0) primary key, data varchar2(50))");
            TestHelper.streamTable(connection, "dbz8884");

            LogInterceptor logInterceptor = new LogInterceptor(UsernameFilterIT.class);

            Configuration config = TestHelper.defaultConfig()
                    .with(OracleConnectorConfig.TABLE_INCLUDE_LIST, "DEBEZIUM\\.DBZ8884")
                    .with(OracleConnectorConfig.LOG_MINING_USERNAME_INCLUDE_LIST, "DEBEZIUM")
                    .with(OracleConnectorConfig.LOG_MINING_USERNAME_EXCLUDE_LIST, "DEBEZIUM")
                    .with(OracleConnectorConfig.LOB_ENABLED, lobEnabled)
                    .build();

            start(OracleConnector.class, config);

            Awaitility.await()
                    .atMost(Duration.ofSeconds(TestHelper.defaultMessageConsumerPollTimeout()))
                    .until(() -> logInterceptor.containsErrorMessage("Connector configuration is not valid. The " +
                            "'log.mining.username.exclude.list' value is invalid: \"log.mining.username.include.list\" is already specified"));
        }
        finally {
            TestHelper.dropTable(connection, "dbz8884");
        }
    }

    @Test
    @SkipWhenAdapterNameIsNot(value = SkipWhenAdapterNameIsNot.AdapterName.LOGMINER_BUFFERED, reason = "Deferred transaction start only applies to buffered mode")
    public void shouldIncludeEventsByUsernameFilterWithDeferredTransactionStart() throws Exception {
        final LogInterceptor processorLogging = TestHelper.getAbstractEventProcessorLogInterceptor();
        processorLogging.setLoggerLevel(AbstractLogMinerStreamingChangeEventSource.class, Level.DEBUG);

        TestHelper.dropTable(connection, "dbz9998");
        TestHelper.dropTable(connection, "dbz9999");
        try {
            connection.execute("CREATE TABLE dbz9998 (id number(9,0), data varchar2(50), primary key(id))");
            connection.execute("CREATE TABLE dbz9999 (id number(9,0), data varchar2(50), primary key(id))");
            TestHelper.streamTable(connection, "dbz9998");
            TestHelper.streamTable(connection, "dbz9999");

            Configuration config = TestHelper.defaultConfig()
                    .with(OracleConnectorConfig.TABLE_INCLUDE_LIST, "DEBEZIUM\\.DBZ9999")
                    .with(OracleConnectorConfig.LOG_MINING_USERNAME_INCLUDE_LIST, "DEBEZIUM")
                    .with(OracleConnectorConfig.LOB_ENABLED, false)
                    .with(OracleConnectorConfig.LOG_MINING_BUFFER_DEFERRED_TRANSACTION_START, true)
                    // This test expects the filtering to occur in the connector, not the query
                    .with(OracleConnectorConfig.LOG_MINING_QUERY_FILTER_MODE, "none")
                    .build();

            start(OracleConnector.class, config);
            assertConnectorIsRunning();

            waitForStreamingRunning(TestHelper.CONNECTOR_NAME, TestHelper.SERVER_NAME);

            final int batchesBeforeTransactionStart = processorLogging.getLogEntriesThatContainsMessage("Processed in ").size();

            // Start the transaction on a table that is not captured and wait for the connector to complete
            // a mining iteration. This ensures the START event is mined before the captured table DML occurs.
            connection.executeWithoutCommitting("INSERT INTO dbz9998 (id,data) values (0,'seed')");

            Awaitility.await()
                    .atMost(Duration.ofSeconds(TestHelper.defaultMessageConsumerPollTimeout()))
                    .until(() -> processorLogging.getLogEntriesThatContainsMessage("Processed in ").size() > batchesBeforeTransactionStart);

            for (int i = 1; i <= 10; i++) {
                connection.executeWithoutCommitting(String.format(
                        "INSERT INTO dbz9999 (id,data) values (%d,'Test%d')", i, i));
            }

            connection.execute("COMMIT");

            SourceRecords sourceRecords = consumeRecordsByTopic(10);

            List<SourceRecord> records = sourceRecords.recordsForTopic(topicName("DEBEZIUM", "DBZ9999"));
            assertThat(records).hasSize(10);

            for (int i = 1; i <= 10; i++) {
                SourceRecord record = records.get(i - 1);
                assertThat(getAfter(record).get("ID")).isEqualTo(i);
                assertThat(getAfter(record).get("DATA")).isEqualTo(String.format("Test%d", i));
                assertThat(getSource(record).get("user_name")).isEqualTo("DEBEZIUM");
            }

            assertNoRecordsToConsume();
        }
        finally {
            TestHelper.dropTable(connection, "dbz9998");
            TestHelper.dropTable(connection, "dbz9999");
        }
    }

    @Test
    @SkipWhenAdapterNameIsNot(value = SkipWhenAdapterNameIsNot.AdapterName.LOGMINER_BUFFERED, reason = "Deferred transaction cache pin only applies to buffered mode")
    public void shouldCaptureDeferredPromotedTransactionAndOverlappedCommitWithCachePinEnabled() throws Exception {
        final LogInterceptor processorLogging = TestHelper.getAbstractEventProcessorLogInterceptor();
        processorLogging.setLoggerLevel(AbstractLogMinerStreamingChangeEventSource.class, Level.DEBUG);

        TestHelper.dropTable(connection, "dbz9998");
        TestHelper.dropTable(connection, "dbz9999");
        try {
            connection.execute("CREATE TABLE dbz9998 (id number(9,0), data varchar2(50), primary key(id))");
            connection.execute("CREATE TABLE dbz9999 (id number(9,0), data varchar2(50), primary key(id))");
            TestHelper.streamTable(connection, "dbz9998");
            TestHelper.streamTable(connection, "dbz9999");

            Configuration config = TestHelper.defaultConfig()
                    .with(OracleConnectorConfig.TABLE_INCLUDE_LIST, "DEBEZIUM\\.DBZ9999")
                    .with(OracleConnectorConfig.LOG_MINING_USERNAME_INCLUDE_LIST, "DEBEZIUM")
                    .with(OracleConnectorConfig.LOB_ENABLED, false)
                    .with(OracleConnectorConfig.LOG_MINING_BUFFER_DEFERRED_TRANSACTION_START, true)
                    .with(OracleConnectorConfig.LOG_MINING_BUFFER_DEFERRED_TRANSACTION_CACHE_PIN, true)
                    .with(OracleConnectorConfig.LOG_MINING_QUERY_FILTER_MODE, "none")
                    .build();

            start(OracleConnector.class, config);
            assertConnectorIsRunning();

            waitForStreamingRunning(TestHelper.CONNECTOR_NAME, TestHelper.SERVER_NAME);

            final int batchesBeforeTransactionStart = processorLogging.getLogEntriesThatContainsMessage("Processed in ").size();

            // Start the deferred transaction on a non-captured table and wait for the sliding window to advance past START
            connection.executeWithoutCommitting("INSERT INTO dbz9998 (id,data) values (0,'seed')");

            Awaitility.await()
                    .atMost(Duration.ofSeconds(TestHelper.defaultMessageConsumerPollTimeout()))
                    .until(() -> processorLogging.getLogEntriesThatContainsMessage("Processed in ").size() > batchesBeforeTransactionStart + 1);

            // Commit an independent transaction on a separate connection so the healing pass overlaps a committed transaction
            try (OracleConnection secondConnection = TestHelper.testConnection()) {
                secondConnection.execute("INSERT INTO dbz9999 (id,data) values (100,'Overlapped')");
            }

            SourceRecords initialRecords = consumeRecordsByTopic(1);
            List<SourceRecord> overlapped = initialRecords.recordsForTopic(topicName("DEBEZIUM", "DBZ9999"));
            assertThat(overlapped).hasSize(1);
            assertThat(getAfter(overlapped.get(0)).get("ID")).isEqualTo(100);

            // Now emit captured DML on the older deferred transaction, triggering promotion and healing
            for (int i = 1; i <= 5; i++) {
                connection.executeWithoutCommitting(String.format(
                        "INSERT INTO dbz9999 (id,data) values (%d,'Pinned%d')", i, i));
            }
            connection.execute("COMMIT");

            SourceRecords healedRecords = consumeRecordsByTopic(5);
            List<SourceRecord> records = healedRecords.recordsForTopic(topicName("DEBEZIUM", "DBZ9999"));
            assertThat(records).hasSize(5);

            for (int i = 1; i <= 5; i++) {
                SourceRecord record = records.get(i - 1);
                assertThat(getAfter(record).get("ID")).isEqualTo(i);
                assertThat(getAfter(record).get("DATA")).isEqualTo(String.format("Pinned%d", i));
                assertThat(getSource(record).get("user_name")).isEqualTo("DEBEZIUM");
            }

            assertNoRecordsToConsume();
        }
        finally {
            TestHelper.dropTable(connection, "dbz9998");
            TestHelper.dropTable(connection, "dbz9999");
        }
    }

    private static String topicName(String schemaName, String tableName) {
        return String.format("%s.%s.%s", TestHelper.SERVER_NAME, schemaName, tableName);
    }

    private static Struct getAfter(SourceRecord record) {
        return ((Struct) record.value()).getStruct(Envelope.FieldName.AFTER);
    }

    private static Struct getSource(SourceRecord record) {
        return ((Struct) record.value()).getStruct(Envelope.FieldName.SOURCE);
    }
}
