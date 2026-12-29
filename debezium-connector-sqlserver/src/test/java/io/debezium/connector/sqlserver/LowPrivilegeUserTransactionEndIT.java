/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.sqlserver;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.connect.source.SourceRecord;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.debezium.config.Configuration;
import io.debezium.config.ConfigurationNames;
import io.debezium.connector.sqlserver.SqlServerConnectorConfig.SnapshotMode;
import io.debezium.connector.sqlserver.util.TestHelper;
import io.debezium.doc.FixFor;
import io.debezium.embedded.async.AbstractAsyncEngineConnectorTest;
import io.debezium.jdbc.JdbcConfiguration;
import io.debezium.junit.logging.LogInterceptor;
import io.debezium.util.Collect;
import io.debezium.util.Testing;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;

/**
 * Verifies that a connector user that is not a member of {@code db_owner} does not get permission warnings from
 * the queries that detect the end of a transaction, and that these queries only run when transaction metadata
 * is enabled.
 */
public class LowPrivilegeUserTransactionEndIT extends AbstractAsyncEngineConnectorTest {

    private static final String LOW_PRIVILEGE_USER = "lowp";
    private static final String LOW_PRIVILEGE_PASSWORD = "Password!";

    private static final String TABLE_TOPIC = "server1.testDB1.dbo.tablea";
    private static final String TRANSACTION_TOPIC = "server1.transaction";

    private static final String HELP_JOBS_MESSAGE = "sys.sp_cdc_help_jobs";
    private static final String POLLING_INTERVAL_WARNING = "Unable to read the CDC capture polling interval";
    private static final String LOG_SCAN_SESSIONS_WARNING = "Unable to query sys.dm_cdc_log_scan_sessions";
    private static final String LOG_SCAN_SESSIONS_FAILURE = "Exception caught while querying sys.dm_cdc_log_scan_sessions";

    private SqlServerConnection connection;

    @BeforeEach
    void before() throws SQLException {
        TestHelper.createTestDatabase();
        connection = TestHelper.testConnection();
        connection.execute(
                "CREATE TABLE tablea (id int primary key, cola varchar(30))",
                "INSERT INTO tablea VALUES(1, 'a')");
        TestHelper.enableTableCdc(connection, "tablea");

        // Only the permissions needed to read the captured data
        connection.execute(
                "IF NOT EXISTS (SELECT 1 FROM sys.server_principals WHERE name = '" + LOW_PRIVILEGE_USER + "') "
                        + "CREATE LOGIN " + LOW_PRIVILEGE_USER + " WITH PASSWORD = '" + LOW_PRIVILEGE_PASSWORD + "', CHECK_POLICY = OFF",
                "CREATE USER " + LOW_PRIVILEGE_USER + " FOR LOGIN " + LOW_PRIVILEGE_USER,
                "GRANT SELECT ON SCHEMA::dbo TO " + LOW_PRIVILEGE_USER,
                "GRANT SELECT ON SCHEMA::cdc TO " + LOW_PRIVILEGE_USER);
        dropMsdbUser();

        initializeConnectorTestFramework();
        Testing.Files.delete(TestHelper.SCHEMA_HISTORY_PATH);
    }

    @AfterEach
    void after() throws SQLException {
        stopConnector();
        if (connection != null) {
            dropMsdbUser();
            connection.close();
        }
    }

    @Test
    @FixFor("debezium/dbz#3401")
    void shouldNotQueryTransactionEndWhenTransactionMetadataIsDisabled() throws Exception {
        final LogInterceptor logInterceptor = new LogInterceptor(SqlServerConnection.class);
        logInterceptor.setLoggerLevel(SqlServerConnection.class, Level.DEBUG);

        start(SqlServerConnector.class, lowPrivilegeConfig(false));
        assertConnectorIsRunning();
        consumeRecordsByTopic(1);
        TestHelper.waitForStreamingStarted();

        connection.execute("INSERT INTO tablea VALUES(2, 'b')");
        assertThat(consumeRecordsByTopic(1).recordsForTopic(TABLE_TOPIC)).hasSize(1);

        // Without the fix, the end of the transaction is checked 10 s after the change, and every 10 s after that.
        Awaitility.await("no transaction end queries")
                .pollInterval(1, TimeUnit.SECONDS)
                .during(25, TimeUnit.SECONDS)
                .atMost(30, TimeUnit.SECONDS)
                .until(() -> logInterceptor.countOccurrences("sys.dm_cdc_log_scan_sessions") == 0);

        assertThat(logInterceptor.countOccurrences(HELP_JOBS_MESSAGE)).isZero();
        assertThat(logInterceptor.countOccurrences(POLLING_INTERVAL_WARNING)).isZero();
    }

    @Test
    @FixFor("debezium/dbz#3401")
    void shouldWarnOnceAndEmitEndWithNextTransactionWhenPermissionsAreMissing() throws Exception {
        final LogInterceptor logInterceptor = new LogInterceptor(SqlServerConnection.class);
        logInterceptor.setLoggerLevel(SqlServerConnection.class, Level.DEBUG);

        start(SqlServerConnector.class, lowPrivilegeConfig(true));
        assertConnectorIsRunning();
        consumeRecordsByTopic(1);
        TestHelper.waitForStreamingStarted();

        assertThat(warnings(logInterceptor, POLLING_INTERVAL_WARNING))
                .singleElement()
                .satisfies(event -> {
                    assertThat(event.getThrowableProxy()).isNull();
                    assertThat(event.getFormattedMessage()).contains("SELECT on msdb.dbo.cdc_jobs");
                });

        connection.execute("INSERT INTO tablea VALUES(2, 'b')");
        final List<SourceRecord> firstTransaction = consumeRecordsByTopic(2).allRecordsInOrder();
        final String firstTxId = assertBeginTransaction(firstTransaction.get(0));

        // The check is repeated, but the missing permission is reported only once and without a stack trace
        Awaitility.await("repeated transaction end checks")
                .atMost(60, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .until(() -> logInterceptor.countOccurrences(LOG_SCAN_SESSIONS_FAILURE) >= 2);
        assertThat(warnings(logInterceptor, LOG_SCAN_SESSIONS_WARNING))
                .singleElement()
                .satisfies(event -> {
                    assertThat(event.getThrowableProxy()).isNull();
                    assertThat(event.getFormattedMessage()).contains("VIEW DATABASE PERFORMANCE STATE");
                });

        // The END event of the first transaction is emitted when the next one arrives
        connection.execute("INSERT INTO tablea VALUES(3, 'c')");
        final List<SourceRecord> secondTransaction = consumeRecordsByTopic(3).allRecordsInOrder();
        assertEndTransaction(secondTransaction.get(0), firstTxId, 1, Collect.hashMapOf("testDB1.dbo.tablea", 1));
        assertBeginTransaction(secondTransaction.get(1));
    }

    @Test
    @FixFor("debezium/dbz#3401")
    void shouldEmitEndWithoutWarningsWhenPermissionsAreGranted() throws Exception {
        connection.execute(
                "USE msdb",
                "CREATE USER " + LOW_PRIVILEGE_USER + " FOR LOGIN " + LOW_PRIVILEGE_USER,
                "GRANT SELECT ON dbo.cdc_jobs TO " + LOW_PRIVILEGE_USER,
                "USE " + TestHelper.TEST_DATABASE_1,
                "GRANT VIEW DATABASE PERFORMANCE STATE TO " + LOW_PRIVILEGE_USER);
        TestHelper.adjustCdcPollingInterval(connection, 1);

        // The interval is read from msdb.dbo.cdc_jobs without db_owner
        try (SqlServerConnection lowPrivilegeConnection = TestHelper.testConnection(TestHelper.defaultConnectorConfig()
                .with(ConfigurationNames.DATABASE_CONFIG_PREFIX + JdbcConfiguration.USER, LOW_PRIVILEGE_USER)
                .with(ConfigurationNames.DATABASE_CONFIG_PREFIX + JdbcConfiguration.PASSWORD, LOW_PRIVILEGE_PASSWORD)
                .with(ConfigurationNames.DATABASE_CONFIG_PREFIX + JdbcConfiguration.ON_CONNECT_STATEMENTS, "USE [" + TestHelper.TEST_DATABASE_1 + "]")
                .build())) {
            assertThat(lowPrivilegeConnection.getCdcCapturePollingInterval()).isEqualTo(Duration.ofSeconds(1));
        }

        final LogInterceptor logInterceptor = new LogInterceptor(SqlServerConnection.class);

        start(SqlServerConnector.class, lowPrivilegeConfig(true));
        assertConnectorIsRunning();
        consumeRecordsByTopic(1);
        TestHelper.waitForStreamingStarted();

        connection.execute("INSERT INTO tablea VALUES(2, 'b')");

        // BEGIN, data, END without a subsequent transaction
        final List<SourceRecord> records = consumeRecordsByTopic(3).allRecordsInOrder();
        final String txId = assertBeginTransaction(records.get(0));
        assertThat(records.get(1).topic()).isEqualTo(TABLE_TOPIC);
        assertEndTransaction(records.get(2), txId, 1, Collect.hashMapOf("testDB1.dbo.tablea", 1));

        assertThat(logInterceptor.countOccurrences(POLLING_INTERVAL_WARNING)).isZero();
        assertThat(logInterceptor.countOccurrences(LOG_SCAN_SESSIONS_WARNING)).isZero();
    }

    private Configuration lowPrivilegeConfig(boolean provideTransactionMetadata) {
        return TestHelper.defaultConfig()
                .with(SqlServerConnectorConfig.USER, LOW_PRIVILEGE_USER)
                .with(SqlServerConnectorConfig.PASSWORD, LOW_PRIVILEGE_PASSWORD)
                .with(SqlServerConnectorConfig.SNAPSHOT_MODE, SnapshotMode.INITIAL)
                .with(SqlServerConnectorConfig.PROVIDE_TRANSACTION_METADATA, provideTransactionMetadata)
                .build();
    }

    private static List<ILoggingEvent> warnings(LogInterceptor logInterceptor, String text) {
        return logInterceptor.getLoggingEvents(text).stream()
                .filter(event -> event.getLevel() == Level.WARN)
                .toList();
    }

    private void dropMsdbUser() throws SQLException {
        connection.execute(
                "USE msdb",
                "IF USER_ID('" + LOW_PRIVILEGE_USER + "') IS NOT NULL DROP USER " + LOW_PRIVILEGE_USER,
                "USE " + TestHelper.TEST_DATABASE_1);
    }
}
