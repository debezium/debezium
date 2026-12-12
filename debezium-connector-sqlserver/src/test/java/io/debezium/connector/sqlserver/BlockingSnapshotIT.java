/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.debezium.connector.sqlserver;

import static io.debezium.pipeline.signal.actions.AbstractSnapshotSignal.SnapshotType.BLOCKING;
import static org.assertj.core.api.Assertions.assertThat;

import java.sql.SQLException;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.debezium.config.CommonConnectorConfig;
import io.debezium.config.Configuration;
import io.debezium.connector.sqlserver.util.ControllableOffsetCommitPolicy;
import io.debezium.connector.sqlserver.util.TestHelper;
import io.debezium.data.Envelope;
import io.debezium.doc.FixFor;
import io.debezium.embedded.EmbeddedEngineConfig;
import io.debezium.jdbc.JdbcConnection;
import io.debezium.pipeline.AbstractBlockingSnapshotTest;
import io.debezium.pipeline.notification.Notification;
import io.debezium.pipeline.notification.channels.SinkNotificationChannel;
import io.debezium.relational.history.SchemaHistory;
import io.debezium.util.Testing;

public class BlockingSnapshotIT extends AbstractBlockingSnapshotTest<SqlServerConnector> {

    private static final int POLLING_INTERVAL = 1;

    private SqlServerConnection connection;

    @BeforeEach
    void before() throws SQLException {
        TestHelper.createTestDatabase();
        connection = TestHelper.testConnection();
        connection.execute(
                "CREATE TABLE a (pk int primary key, aa int)",
                "CREATE TABLE b (pk int primary key, aa int)",
                "CREATE TABLE debezium_signal (id varchar(64), type varchar(32), data varchar(2048))");
        TestHelper.enableTableCdc(connection, "debezium_signal");
        TestHelper.adjustCdcPollingInterval(connection, POLLING_INTERVAL);

        initializeConnectorTestFramework();
        Testing.Files.delete(TestHelper.SCHEMA_HISTORY_PATH);
    }

    @AfterEach
    void after() throws SQLException {
        ControllableOffsetCommitPolicy.disable();
        if (connection != null) {
            connection.close();
        }
    }

    @Override
    protected void populateTable() throws SQLException {
        super.populateTable();
        TestHelper.enableTableCdc(connection, "a");
    }

    @Override
    protected Class<SqlServerConnector> connectorClass() {
        return SqlServerConnector.class;
    }

    @Override
    protected JdbcConnection databaseConnection() {
        return connection;
    }

    @Override
    protected JdbcConnection newDatabaseConnection() {
        return TestHelper.testConnection();
    }

    @Override
    protected String topicName() {
        return "server1.testDB1.dbo.a";
    }

    @Override
    protected List<String> topicNames() {
        return List.of("server1.testDB1.dbo.a", "server1.testDB1.dbo.b");
    }

    @Override
    protected String tableName() {
        return "testDB1.dbo.a";
    }

    @Override
    protected List<String> tableNames() {
        return List.of("testDB1.dbo.a", "testDB1.dbo.b");
    }

    @Override
    protected String signalTableName() {
        return "dbo.debezium_signal";
    }

    @Override
    protected String signalExcludingColumnIncludeList() {
        return "dbo.a.pk,dbo.a.aa";
    }

    @Override
    protected String escapedTableDataCollectionId() {
        return "\\\"testDB1\\\".\\\"dbo\\\".\\\"a\\\"";
    }

    @Override
    protected Configuration.Builder config() {
        return TestHelper.defaultConfig()
                .with(SqlServerConnectorConfig.SNAPSHOT_MODE, SqlServerConnectorConfig.SnapshotMode.INITIAL)
                .with(SqlServerConnectorConfig.SIGNAL_DATA_COLLECTION, "testDB1.dbo.debezium_signal");
    }

    @Override
    protected Configuration.Builder mutableConfig(boolean signalTableOnly, boolean storeOnlyCapturedDdl) {

        return TestHelper.defaultConfig()
                .with(SqlServerConnectorConfig.SNAPSHOT_MODE, SqlServerConnectorConfig.SnapshotMode.INITIAL)
                .with(SqlServerConnectorConfig.SIGNAL_DATA_COLLECTION, "testDB1.dbo.debezium_signal")
                .with(SqlServerConnectorConfig.SNAPSHOT_MODE_TABLES, tableName())
                .with(SchemaHistory.STORE_ONLY_CAPTURED_TABLES_DDL, storeOnlyCapturedDdl);
    }

    @Override
    protected void waitForCdcTransactionPropagation(int expectedTransactions) throws Exception {
        TestHelper.waitForCdcTransactionPropagation(connection, TestHelper.TEST_DATABASE_1, expectedTransactions);
    }

    @Override
    protected String connector() {
        return "sql_server";
    }

    @Override
    protected String server() {
        return TestHelper.TEST_SERVER_NAME;
    }

    @Override
    protected String task() {
        return "0";
    }

    @Override
    protected String database() {
        return TestHelper.TEST_DATABASE_1;
    }

    @Override
    protected int insertMaxSleep() {
        return 100;
    }

    @Test
    @FixFor("debezium/dbz#3224")
    void blockingSnapshotCompletesWhenNotificationIsSentWhileTheQueueIsFull() throws Exception {
        ControllableOffsetCommitPolicy.disable();
        populateTable();
        populateTable(connection, "b", ROW_COUNT);
        TestHelper.enableTableCdc(connection, "b");

        final Configuration config = mutableConfig(false, false)
                .with(SqlServerConnectorConfig.SNAPSHOT_MODE, SqlServerConnectorConfig.SnapshotMode.NO_DATA)
                .with(CommonConnectorConfig.NOTIFICATION_ENABLED_CHANNELS, "sink")
                .with(SinkNotificationChannel.NOTIFICATION_TOPIC, "io.debezium.notification")
                .with(CommonConnectorConfig.MAX_QUEUE_SIZE, 2)
                .with(CommonConnectorConfig.MAX_BATCH_SIZE, 1)
                .with(EmbeddedEngineConfig.OFFSET_COMMIT_POLICY, ControllableOffsetCommitPolicy.class.getName())
                .build();

        start(SqlServerConnector.class, config);
        assertConnectorIsRunning();
        TestHelper.waitForStreamingStarted();

        // Produce a change record so that the connector stores an offset when it is stopped. The second
        // capture instance and the snapshot signal are created afterwards, so the restarted connector
        // streams them and keeps the notification pending until a commit happens.
        connection.execute("INSERT INTO a VALUES (2000, 2000)");
        consumeRecords(1);

        stopConnector();

        TestHelper.enableTableCdc(connection, "a", "dbo_a_v2");
        sendAdHocSnapshotSignalWithAdditionalConditionWithSurrogateKey("", "", BLOCKING, tableNames().get(1));

        start(SqlServerConnector.class, config);
        assertConnectorIsRunning();
        TestHelper.waitForStreamingStarted();

        // The commit policy is disabled while the blocking snapshot starts filling the queue. As soon as
        // snapshot records flow, the next commit records the pending notification with the queue full.
        final String snapshotTopic = topicNames().get(1);
        int snapshotRecords = 0;
        final long deadline = System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(60);
        while (snapshotRecords < ROW_COUNT && System.currentTimeMillis() < deadline) {
            final SourceRecord record = consumeRecord();
            if (record == null) {
                continue;
            }
            if (isSnapshotRecord(record, snapshotTopic)) {
                snapshotRecords++;
                ControllableOffsetCommitPolicy.enable();
            }
        }

        assertThat(snapshotRecords)
                .withFailMessage("The blocking snapshot did not complete, only %d of %d records were exported", snapshotRecords, ROW_COUNT)
                .isEqualTo(ROW_COUNT);

        // Streaming must resume and the deferred Capture Instance notification must be sent afterwards.
        connection.execute("INSERT INTO b VALUES (2000, 2000)");

        SourceRecord completedNotification = null;
        boolean streamingResumed = false;
        final long postSnapshotDeadline = System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(30);
        while ((completedNotification == null || !streamingResumed) && System.currentTimeMillis() < postSnapshotDeadline) {
            final SourceRecord record = consumeRecord();
            if (record == null) {
                continue;
            }
            if (isCaptureInstanceCompletedNotification(record)) {
                completedNotification = record;
            }
            else if (isStreamingRecord(record, snapshotTopic)) {
                streamingResumed = true;
            }
        }

        assertThat(streamingResumed)
                .withFailMessage("Streaming did not resume after the blocking snapshot")
                .isTrue();
        assertThat(completedNotification)
                .withFailMessage("The Capture Instance COMPLETED notification was not sent after the blocking snapshot")
                .isNotNull();
    }

    private static boolean isSnapshotRecord(SourceRecord record, String topicName) {
        return topicName.equals(record.topic()) && Envelope.Operation.READ.code().equals(operation(record));
    }

    private static boolean isStreamingRecord(SourceRecord record, String topicName) {
        return topicName.equals(record.topic()) && Envelope.Operation.CREATE.code().equals(operation(record));
    }

    private static boolean isCaptureInstanceCompletedNotification(SourceRecord record) {
        if (!"io.debezium.notification".equals(record.topic()) || !(record.value() instanceof Struct)) {
            return false;
        }
        final Struct value = (Struct) record.value();
        return "Capture Instance".equals(value.getString(Notification.AGGREGATE_TYPE))
                && "COMPLETED".equals(value.getString(Notification.TYPE));
    }

    private static String operation(SourceRecord record) {
        return ((Struct) record.value()).getString(Envelope.FieldName.OPERATION);
    }
}
