/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.debezium.connector.postgresql;

import static io.debezium.junit.EqualityCheck.LESS_THAN;
import static io.debezium.pipeline.signal.actions.AbstractSnapshotSignal.SnapshotType.BLOCKING;
import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Path;
import java.nio.file.Paths;
import java.sql.SQLException;
import java.util.List;

import org.apache.kafka.connect.data.Struct;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.debezium.config.CommonConnectorConfig;
import io.debezium.config.Configuration;
import io.debezium.connector.postgresql.PostgresConnectorConfig.SnapshotMode;
import io.debezium.connector.postgresql.connection.ReplicationConnection;
import io.debezium.connector.postgresql.junit.SkipWhenDecoderPluginNameIsNot;
import io.debezium.connector.postgresql.junit.SkipWhenDecoderPluginNameIsNot.DecoderPluginName;
import io.debezium.doc.FixFor;
import io.debezium.jdbc.JdbcConnection;
import io.debezium.junit.SkipWhenDatabaseVersion;
import io.debezium.pipeline.AbstractBlockingSnapshotTest;
import io.debezium.pipeline.signal.channels.FileSignalChannel;
import io.debezium.pipeline.source.AbstractSnapshotChangeEventSource;

public class BlockingSnapshotIT extends AbstractBlockingSnapshotTest<PostgresConnector> {

    private static final String TOPIC_NAME = "test_server.s1.a";

    private static final String SETUP_TABLES_STMT = "DROP SCHEMA IF EXISTS s1 CASCADE;" +
            "CREATE SCHEMA s1;" +
            "CREATE TABLE s1.a (pk SERIAL, aa integer, PRIMARY KEY(pk));" +
            "CREATE TABLE s1.b (pk SERIAL, aa integer, PRIMARY KEY(pk));" +
            "CREATE TABLE s1.debezium_signal (id varchar(64), type varchar(32), data varchar(2048))";

    protected final Path signalsFile = Paths.get("src", "test", "resources")
            .resolve("debezium_signaling_blocking_file.txt");

    @BeforeEach
    void before() throws SQLException {

        TestHelper.dropAllSchemas();
        TestHelper.dropDefaultReplicationSlot();
        TestHelper.dropPublication();

        TestHelper.createDefaultReplicationSlot();
        TestHelper.execute(SETUP_TABLES_STMT);
        TestHelper.createPublicationForAllTables();
        initializeConnectorTestFramework();
    }

    @AfterEach
    void after() {
        stopConnector();
        TestHelper.dropDefaultReplicationSlot();
        TestHelper.dropPublication();
    }

    protected Configuration.Builder config() {
        return TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.NO_DATA.getValue())
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.TRUE)
                .with(PostgresConnectorConfig.SIGNAL_DATA_COLLECTION, "s1.debezium_signal")
                .with(PostgresConnectorConfig.INCREMENTAL_SNAPSHOT_CHUNK_SIZE, 10)
                .with(PostgresConnectorConfig.SCHEMA_INCLUDE_LIST, "s1")
                .with(CommonConnectorConfig.SIGNAL_ENABLED_CHANNELS, "source")
                .with(CommonConnectorConfig.SIGNAL_POLL_INTERVAL_MS, 5);
    }

    @Override
    protected Configuration.Builder mutableConfig(boolean signalTableOnly, boolean storeOnlyCapturedDdl) {

        return TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.INITIAL.getValue())
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.FALSE)
                .with(PostgresConnectorConfig.SIGNAL_DATA_COLLECTION, "s1.debezium_signal")
                .with(CommonConnectorConfig.SIGNAL_POLL_INTERVAL_MS, 5)
                .with(PostgresConnectorConfig.INCREMENTAL_SNAPSHOT_CHUNK_SIZE, 10)
                .with(PostgresConnectorConfig.SCHEMA_INCLUDE_LIST, "s1")
                .with(PostgresConnectorConfig.SNAPSHOT_MODE_TABLES, "s1.a")
                .with(PostgresConnectorConfig.INCLUDE_SCHEMA_CHANGES, true);
    }

    @Override
    protected Class<PostgresConnector> connectorClass() {
        return PostgresConnector.class;
    }

    @Override
    protected JdbcConnection databaseConnection() {
        return TestHelper.create();
    }

    @Override
    protected String topicName() {
        return TOPIC_NAME;
    }

    @Override
    public List<String> topicNames() {
        return List.of(TOPIC_NAME, "test_server.s1.b");
    }

    @Override
    protected String tableName() {
        return "s1.a";
    }

    @Override
    protected List<String> tableNames() {
        return List.of("s1.a", "s1.b");
    }

    @Override
    protected String signalTableName() {
        return "s1.debezium_signal";
    }

    @Override
    protected String escapedTableDataCollectionId() {
        return "\\\"s1\\\".\\\"a\\\"";
    }

    @Override
    protected String connector() {
        return "postgres";
    }

    @Override
    protected String server() {
        return TestHelper.TEST_SERVER;
    }

    @FixFor("DBZ-7311")
    @Test
    void executeBlockingSnapshotWhenSnapshotModeIsNever() throws Exception {
        // Testing.Print.enable();

        // Avoid to start the streaming from data inserted before the connector start
        TestHelper.dropDefaultReplicationSlot();
        TestHelper.dropPublication();

        populateTable();

        startConnector();

        sendAdHocSnapshotSignalWithAdditionalConditionWithSurrogateKey("", "", BLOCKING, tableDataCollectionId());

        waitForLogMessage("Snapshot completed", AbstractSnapshotChangeEventSource.class);

        int signalingRecords = 1;

        assertRecordsFromSnapshotAndStreamingArePresent(ROW_COUNT, consumeRecordsByTopic(ROW_COUNT + signalingRecords, 10));

        insertRecords(ROW_COUNT, ROW_COUNT * 2);

        assertStreamingRecordsArePresent(ROW_COUNT, consumeRecordsByTopic(ROW_COUNT, 10));

    }

    @FixFor("DBZ-7312")
    @Test
    void executeBlockingSnapshotWhenASnapshotAlreadyExecuted() throws Exception {
        // Testing.Print.enable();

        // Avoid to start the streaming from data inserted before the connector start
        TestHelper.dropDefaultReplicationSlot();
        TestHelper.dropPublication();

        populateTable();

        startConnectorWithSnapshot(x -> mutableConfig(true, true)
                .with(CommonConnectorConfig.SNAPSHOT_MODE_TABLES, "not exist")
                .with(PostgresConnectorConfig.SLOT_NAME, "snapshot_mode_initial_crash4")

        );

        sendAdHocSnapshotSignalWithAdditionalConditionWithSurrogateKey("", "", BLOCKING, tableDataCollectionId());

        waitForLogMessage("Snapshot completed", AbstractSnapshotChangeEventSource.class);

        int signalingRecords = 1;

        assertRecordsFromSnapshotAndStreamingArePresent(ROW_COUNT, consumeRecordsByTopic(ROW_COUNT + signalingRecords, 10));

        insertRecords(ROW_COUNT, ROW_COUNT * 2);

        assertStreamingRecordsArePresent(ROW_COUNT, consumeRecordsByTopic(ROW_COUNT, 10));

    }

    @Test
    void executeBlockingSnapshotJustAfterInitialSnapshotAndNoEventStreamedYet() throws Exception {
        // Testing.Print.enable();

        populateTable();

        startConnectorWithSnapshot(x -> mutableConfig(false, false)
                .with(FileSignalChannel.SIGNAL_FILE, signalsFile.toString())
                .with(CommonConnectorConfig.SIGNAL_ENABLED_CHANNELS, "file"));

        waitForSnapshotToBeCompleted(connector(), server(), task(), database());

        SourceRecords consumedRecordsByTopic = consumeRecordsByTopic(ROW_COUNT, 10);
        assertRecordsFromSnapshotAndStreamingArePresent(ROW_COUNT, consumedRecordsByTopic);

        sendExecuteSnapshotFileSignal(tableDataCollectionId(), BLOCKING.name(), signalsFile);

        waitForLogMessage("Snapshot completed", AbstractSnapshotChangeEventSource.class);

        assertRecordsFromSnapshotAndStreamingArePresent((ROW_COUNT), consumeRecordsByTopic((ROW_COUNT), 10));

        insertRecords(ROW_COUNT, ROW_COUNT * 2);

        assertStreamingRecordsArePresent(ROW_COUNT, consumeRecordsByTopic(ROW_COUNT, 10));

    }

    @Test
    @FixFor("debezium/dbz#2375")
    @SkipWhenDecoderPluginNameIsNot(value = DecoderPluginName.PGOUTPUT, reason = "Publication column lists only apply to pgoutput")
    @SkipWhenDatabaseVersion(check = LESS_THAN, major = 15, reason = "Publication column lists are supported only on Postgres 15+")
    void decodeStreamingAgainstPublicationColumnListAfterBlockingSnapshot() throws Exception {
        // Testing.Print.enable();

        // the publication column list leaves out 'excl', which sits between published columns
        TestHelper.dropPublication();
        TestHelper.execute(
                "CREATE TABLE s1.collist_table (pk int, aa integer, excl integer, bb integer, PRIMARY KEY(pk));",
                "CREATE PUBLICATION " + ReplicationConnection.Builder.DEFAULT_PUBLICATION_NAME
                        + " FOR TABLE s1.debezium_signal, s1.collist_table (pk, aa, bb);");

        startConnector(x -> x
                .with(PostgresConnectorConfig.PUBLICATION_AUTOCREATE_MODE, PostgresConnectorConfig.AutoCreateMode.DISABLED.getValue())
                .with(PostgresConnectorConfig.TABLE_INCLUDE_LIST, "s1.collist_table")
                .with(PostgresConnectorConfig.COLUMN_EXCLUDE_LIST, "s1.collist_table.excl"));

        // the first change sends the RELATION message for the table in this replication session
        TestHelper.execute("INSERT INTO s1.collist_table (pk, aa, excl, bb) VALUES (1, 10, 100, 1000)");
        assertNextColumnListRecord("c", 1, 10, 1000);

        // the snapshot refreshes the table from JDBC metadata, with all its columns
        sendAdHocSnapshotSignalWithAdditionalConditionWithSurrogateKey("", "", BLOCKING, "s1.collist_table");
        assertNextColumnListRecord("r", 1, 10, 1000);

        // pgoutput does not resend the RELATION message, so the tuple still holds only the published columns
        TestHelper.execute("INSERT INTO s1.collist_table (pk, aa, excl, bb) VALUES (2, 20, 200, 2000)");
        assertNextColumnListRecord("c", 2, 20, 2000);
    }

    private void assertNextColumnListRecord(String operation, int pk, int aa, int bb) throws InterruptedException {
        final var topicName = "test_server.s1.collist_table";

        final var records = consumeRecordsByTopicUntil((cnt, r) -> r.topic().equals(topicName)).recordsForTopic(topicName);
        assertThat(records).hasSize(1);
        final Struct value = (Struct) records.get(0).value();
        assertThat(value.getString("op")).isEqualTo(operation);
        final Struct after = value.getStruct("after");
        assertThat(after.schema().field("excl")).isNull();
        assertThat(after.getInt32("pk")).isEqualTo(pk);
        assertThat(after.getInt32("aa")).isEqualTo(aa);
        assertThat(after.getInt32("bb")).isEqualTo(bb);
    }
}
