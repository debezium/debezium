/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.debezium.connector.oracle;

import static io.debezium.pipeline.signal.actions.AbstractSnapshotSignal.SnapshotType.BLOCKING;
import static org.assertj.core.api.Assertions.assertThat;

import java.sql.SQLException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.debezium.config.Configuration;
import io.debezium.connector.oracle.OracleConnectorConfig.BlockingSnapshotBoundaryMode;
import io.debezium.connector.oracle.junit.SkipOnDatabaseParameter;
import io.debezium.connector.oracle.junit.SkipWhenAdapterNameIsNot;
import io.debezium.connector.oracle.util.TestHelper;
import io.debezium.data.Envelope;
import io.debezium.doc.FixFor;
import io.debezium.jdbc.JdbcConnection;
import io.debezium.pipeline.AbstractBlockingSnapshotTest;
import io.debezium.pipeline.source.AbstractSnapshotChangeEventSource;
import io.debezium.relational.history.SchemaHistory;
import io.debezium.util.Testing;

public class BlockingSnapshotIT extends AbstractBlockingSnapshotTest<OracleConnector> {

    private OracleConnection connection;

    @BeforeEach
    void before() throws Exception {
        connection = TestHelper.testConnection();

        TestHelper.dropAllTables();

        connection.execute("CREATE TABLE a (pk numeric(9,0) primary key, aa numeric(9,0))");
        connection.execute("CREATE TABLE b (pk numeric(9,0) primary key, aa numeric(9,0))");
        connection.execute("GRANT INSERT on a to " + TestHelper.getConnectorUserName());
        connection.execute("GRANT INSERT on b to " + TestHelper.getConnectorUserName());
        TestHelper.streamTable(connection, "a");
        TestHelper.streamTable(connection, "b");

        TestHelper.dropTable(connection, "debezium_signal");
        connection.execute("CREATE TABLE debezium_signal (id varchar2(64), type varchar2(32), data varchar2(2048))");
        connection.execute("GRANT INSERT on debezium_signal to " + TestHelper.getConnectorUserName());
        TestHelper.streamTable(connection, "debezium_signal");

        setConsumeTimeout(TestHelper.defaultMessageConsumerPollTimeout(), TimeUnit.SECONDS);
        initializeConnectorTestFramework();
        Testing.Files.delete(TestHelper.SCHEMA_HISTORY_PATH);
    }

    @AfterEach
    void after() throws Exception {
        stopConnector();
        if (connection != null) {
            TestHelper.dropAllTables();
            connection.close();
        }
    }

    @Test
    @FixFor("debezium/dbz#3299")
    @SkipOnDatabaseParameter(parameterName = "max_string_size", value = "EXTENDED", reason = "DDL assertion carries special collation clause")
    @Override
    public void readsSchemaOnlyForSignaledTables() throws Exception {
        super.readsSchemaOnlyForSignaledTables();
    }

    @Test
    @SkipWhenAdapterNameIsNot(value = SkipWhenAdapterNameIsNot.AdapterName.LOGMINER_BUFFERED)
    public void blockingSnapshotShouldIncludeChangesCommittedWhileLongRunningTransactionIsOpen() throws Exception {
        final List<SourceRecord> snapshotRecords = executeBlockingSnapshotWithLongRunningTransaction(BlockingSnapshotBoundaryMode.READ_POSITION);

        // Read as of the streaming read position, the snapshot sees the changes that streaming
        // emitted before it paused: the insert of 100, the update of 1 and the delete of 2.
        assertThat(snapshotValuesByKey(snapshotRecords)).containsExactlyInAnyOrderEntriesOf(Map.of(
                1, 999, 3, 3, 4, 4, 5, 5, 6, 6, 7, 7, 8, 8, 9, 9, 10, 10, 100, 100));
    }

    @Test
    @SkipWhenAdapterNameIsNot(value = SkipWhenAdapterNameIsNot.AdapterName.LOGMINER_BUFFERED)
    public void blockingSnapshotShouldIncludeChangesCommittedWhileLongRunningTransactionIsOpenWithDeferredTransactionStart() throws Exception {
        final List<SourceRecord> snapshotRecords = executeBlockingSnapshotWithLongRunningTransaction(BlockingSnapshotBoundaryMode.READ_POSITION, true);

        assertThat(snapshotValuesByKey(snapshotRecords)).containsExactlyInAnyOrderEntriesOf(Map.of(
                1, 999, 3, 3, 4, 4, 5, 5, 6, 6, 7, 7, 8, 8, 9, 9, 10, 10, 100, 100));
    }

    @Test
    @SkipWhenAdapterNameIsNot(value = SkipWhenAdapterNameIsNot.AdapterName.LOGMINER_BUFFERED)
    public void blockingSnapshotWithOffsetBoundaryModeReadsAsOfOffsetScnWithDeferredTransactionStart() throws Exception {
        final List<SourceRecord> snapshotRecords = executeBlockingSnapshotWithLongRunningTransaction(BlockingSnapshotBoundaryMode.OFFSET, true);

        assertThat(snapshotValuesByKey(snapshotRecords)).containsExactlyInAnyOrderEntriesOf(Map.of(
                1, 1, 2, 2, 3, 3, 4, 4, 5, 5, 6, 6, 7, 7, 8, 8, 9, 9, 10, 10));
    }

    @Test
    @SkipWhenAdapterNameIsNot(value = SkipWhenAdapterNameIsNot.AdapterName.LOGMINER_BUFFERED)
    public void blockingSnapshotWithOffsetBoundaryModeReadsAsOfOffsetScn() throws Exception {
        final List<SourceRecord> snapshotRecords = executeBlockingSnapshotWithLongRunningTransaction(BlockingSnapshotBoundaryMode.OFFSET);

        // Read as of the offset SCN, which the open transaction holds back, the snapshot misses the
        // changes that streaming emitted before it paused. This is the behavior before the
        // log.mining.blocking.snapshot.boundary.mode option, kept by its 'offset' value.
        assertThat(snapshotValuesByKey(snapshotRecords)).containsExactlyInAnyOrderEntriesOf(Map.of(
                1, 1, 2, 2, 3, 3, 4, 4, 5, 5, 6, 6, 7, 7, 8, 8, 9, 9, 10, 10));
    }

    /**
     * Runs a blocking snapshot of table A while a transaction that started earlier is still open, and
     * returns the snapshot records of table A.
     * <ol>
     *     <li>The initial snapshot captures rows 1 to 10 of table A.</li>
     *     <li>A second connection inserts into table B without committing. The buffered transaction
     *     holds the offset SCN back at its start.</li>
     *     <li>Row 100 is inserted, row 1 updated and row 2 deleted, and these changes are committed and
     *     streamed. Their commit SCNs are after the start of the open transaction.</li>
     *     <li>A blocking snapshot of table A is signalled.</li>
     *     <li>The open transaction is committed, and its insert must still be streamed.</li>
     * </ol>
     */
    private List<SourceRecord> executeBlockingSnapshotWithLongRunningTransaction(BlockingSnapshotBoundaryMode mode) throws Exception {
        return executeBlockingSnapshotWithLongRunningTransaction(mode, false);
    }

    private List<SourceRecord> executeBlockingSnapshotWithLongRunningTransaction(BlockingSnapshotBoundaryMode mode, boolean deferredTransactionStart)
            throws Exception {
        for (int pk = 1; pk <= 10; pk++) {
            connection.executeWithoutCommitting(String.format("INSERT INTO a (pk, aa) VALUES (%d, %d)", pk, pk));
        }
        connection.commit();

        startConnectorWithSnapshot(x -> config()
                .with(OracleConnectorConfig.LOG_MINING_BLOCKING_SNAPSHOT_BOUNDARY_MODE, mode.getValue())
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_DEFERRED_TRANSACTION_START, deferredTransactionStart));
        waitForSnapshotToBeCompleted(connector(), server(), task(), database());

        assertThat(consumeRecordsByTopic(10).recordsForTopic(topicName())).hasSize(10);

        final List<SourceRecord> snapshotRecords;
        try (OracleConnection longRunning = TestHelper.testConnection()) {
            longRunning.setAutoCommit(false);
            longRunning.executeWithoutCommitting("INSERT INTO b (pk, aa) VALUES (1, 1)");

            connection.executeWithoutCommitting("INSERT INTO a (pk, aa) VALUES (100, 100)");
            connection.executeWithoutCommitting("UPDATE a SET aa = 999 WHERE pk = 1");
            connection.executeWithoutCommitting("DELETE FROM a WHERE pk = 2");
            connection.commit();

            // Streaming has read past these commits once it has emitted them: insert, update, delete
            // and the delete's tombstone.
            assertThat(consumeRecordsByTopic(4).recordsForTopic(topicName())).hasSize(4);

            sendAdHocSnapshotSignalWithAdditionalConditionWithSurrogateKey("", "", BLOCKING, tableDataCollectionId());
            waitForLogMessage("Snapshot completed", AbstractSnapshotChangeEventSource.class);

            // The 10 snapshot records of table A and the signal record
            snapshotRecords = consumeRecordsByTopic(11).recordsForTopic(topicName());
            assertThat(snapshotRecords).hasSize(10);
            assertThat(snapshotRecords).allSatisfy(record -> assertThat(((Struct) record.value()).getString(Envelope.FieldName.OPERATION))
                    .isEqualTo(Envelope.Operation.READ.code()));

            longRunning.commit();
        }

        // The open transaction was not in the snapshot, so streaming must emit it when it commits
        final List<SourceRecord> tableB = consumeRecordsByTopic(1).recordsForTopic(topicNames().get(1));
        assertThat(tableB).hasSize(1);
        final Struct after = ((Struct) tableB.get(0).value()).getStruct(Envelope.FieldName.AFTER);
        assertThat(((Number) after.get(pkFieldName())).intValue()).isEqualTo(1);

        assertNoRecordsToConsume();
        return snapshotRecords;
    }

    @Test
    @SkipWhenAdapterNameIsNot(value = SkipWhenAdapterNameIsNot.AdapterName.LOGMINER_BUFFERED)
    public void blockingSnapshotShouldStreamDeferredTransactionThatChangesCapturedTableAfterThePause() throws Exception {
        connection.execute("CREATE TABLE c (pk numeric(9,0) primary key, aa numeric(9,0))");
        insertRowsOneToTen();

        startConnectorWithSnapshot(x -> config()
                .with(OracleConnectorConfig.LOG_MINING_BLOCKING_SNAPSHOT_BOUNDARY_MODE, BlockingSnapshotBoundaryMode.READ_POSITION.getValue())
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_DEFERRED_TRANSACTION_START, true)
                .with(OracleConnectorConfig.TABLE_EXCLUDE_LIST, "DEBEZIUM\\.C"));
        waitForSnapshotToBeCompleted(connector(), server(), task(), database());
        assertThat(consumeRecordsByTopic(10).recordsForTopic(topicName())).hasSize(10);

        try (OracleConnection longRunning = TestHelper.testConnection()) {
            // A change to a table that is not captured: the transaction stays deferred (START only)
            longRunning.setAutoCommit(false);
            longRunning.executeWithoutCommitting("INSERT INTO c (pk, aa) VALUES (1, 1)");

            commitChangesToTableA();
            assertThat(consumeRecordsByTopic(4).recordsForTopic(topicName())).hasSize(4);

            sendAdHocSnapshotSignalWithAdditionalConditionWithSurrogateKey("", "", BLOCKING, tableDataCollectionId());
            waitForLogMessage("Snapshot completed", AbstractSnapshotChangeEventSource.class);

            final List<SourceRecord> snapshotRecords = consumeRecordsByTopic(11).recordsForTopic(topicName());
            assertThat(snapshotValuesByKey(snapshotRecords)).containsExactlyInAnyOrderEntriesOf(Map.of(
                    1, 999, 3, 3, 4, 4, 5, 5, 6, 6, 7, 7, 8, 8, 9, 9, 10, 10, 100, 100));

            // The deferred transaction changes a captured table after the snapshot, then commits
            longRunning.executeWithoutCommitting("INSERT INTO b (pk, aa) VALUES (1, 1)");
            longRunning.commit();
        }

        assertTableBRecordStreamed();
        assertNoRecordsToConsume();
    }

    private void insertRowsOneToTen() throws SQLException {
        for (int pk = 1; pk <= 10; pk++) {
            connection.executeWithoutCommitting(String.format("INSERT INTO a (pk, aa) VALUES (%d, %d)", pk, pk));
        }
        connection.commit();
    }

    private void commitChangesToTableA() throws SQLException {
        connection.executeWithoutCommitting("INSERT INTO a (pk, aa) VALUES (100, 100)");
        connection.executeWithoutCommitting("UPDATE a SET aa = 999 WHERE pk = 1");
        connection.executeWithoutCommitting("DELETE FROM a WHERE pk = 2");
        connection.commit();
    }

    private void assertTableBRecordStreamed() throws InterruptedException {
        final List<SourceRecord> tableB = consumeRecordsByTopic(1).recordsForTopic(topicNames().get(1));
        assertThat(tableB).hasSize(1);
        final Struct after = ((Struct) tableB.get(0).value()).getStruct(Envelope.FieldName.AFTER);
        assertThat(((Number) after.get(pkFieldName())).intValue()).isEqualTo(1);
    }

    private Map<Integer, Integer> snapshotValuesByKey(List<SourceRecord> records) {
        final Map<Integer, Integer> values = new HashMap<>();
        for (SourceRecord record : records) {
            final Struct after = ((Struct) record.value()).getStruct(Envelope.FieldName.AFTER);
            values.put(((Number) after.get(pkFieldName())).intValue(), ((Number) after.get(valueFieldName())).intValue());
        }
        return values;
    }

    @Override
    protected void waitForConnectorToStart() {
        super.waitForConnectorToStart();
        try {
            waitForStreamingRunning(TestHelper.CONNECTOR_NAME, TestHelper.SERVER_NAME);
        }
        catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
    }

    @Override
    protected Class<OracleConnector> connectorClass() {
        return OracleConnector.class;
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
        return "server1.DEBEZIUM.A";
    }

    @Override
    protected List<String> topicNames() {
        return List.of("server1.DEBEZIUM.A", "server1.DEBEZIUM.B");
    }

    @Override
    protected String tableName() {
        return "DEBEZIUM.A";
    }

    @Override
    protected List<String> tableNames() {
        return List.of("DEBEZIUM.A", "DEBEZIUM.B");
    }

    @Override
    protected String tableDataCollectionId() {
        return TestHelper.getDatabaseName() + ".DEBEZIUM.A";
    }

    @Override
    protected String escapedTableDataCollectionId() {
        return "\\\"" + TestHelper.getDatabaseName() + "\\\".\\\"DEBEZIUM\\\".\\\"A\\\"";
    }

    @Override
    protected List<String> tableDataCollectionIds() {
        return List.of(TestHelper.getDatabaseName() + ".DEBEZIUM.A", TestHelper.getDatabaseName() + ".DEBEZIUM.B");
    }

    @Override
    protected String signalTableName() {
        return "DEBEZIUM.DEBEZIUM_SIGNAL";
    }

    @Override
    protected Configuration.Builder config() {
        return TestHelper.defaultConfig()
                .with(OracleConnectorConfig.SNAPSHOT_MODE, OracleConnectorConfig.SnapshotMode.INITIAL)
                .with(OracleConnectorConfig.SIGNAL_DATA_COLLECTION, TestHelper.getDatabaseName() + ".DEBEZIUM.DEBEZIUM_SIGNAL")
                .with(OracleConnectorConfig.SCHEMA_INCLUDE_LIST, "DEBEZIUM")
                .with(OracleConnectorConfig.SNAPSHOT_MODE_TABLES, TestHelper.getDatabaseName() + ".DEBEZIUM.A")
                .with(OracleConnectorConfig.INCLUDE_SCHEMA_CHANGES, false);
    }

    @Override
    protected Configuration.Builder mutableConfig(boolean signalTableOnly, boolean storeOnlyCapturedDdl) {
        return config();
    }

    @Override
    protected Configuration.Builder historizedMutableConfig(boolean signalTableOnly, boolean storeOnlyCapturedDdl) {
        return config()
                .with(OracleConnectorConfig.INCLUDE_SCHEMA_CHANGES, true)
                .with(SchemaHistory.STORE_ONLY_CAPTURED_TABLES_DDL, true);
    }

    @Override
    protected String valueFieldName() {
        return "AA";
    }

    @Override
    protected String pkFieldName() {
        return "PK";
    }

    @Override
    protected String alterTableAddColumnStatement(String tableName) {
        return "ALTER TABLE " + tableName + " ADD col3 INTEGER DEFAULT 0";
    }

    @Override
    protected String connector() {
        return "oracle";
    }

    @Override
    protected String server() {
        return TestHelper.SERVER_NAME;
    }

    @Override
    protected int expectedDdlsCount() {
        return 4;
    }

    @Override
    protected void assertDdl(List<String> schemaChangesDdls) {
        assertThat(schemaChangesDdls.get(schemaChangesDdls.size() - 1)).isEqualTo("\n" +
                "  CREATE TABLE \"DEBEZIUM\".\"B\" \n" +
                "   (\t\"PK\" NUMBER(9,0), \n" +
                "\t\"AA\" NUMBER(9,0), \n" +
                "\t PRIMARY KEY (\"PK\")\n" +
                "  USING INDEX  ENABLE, \n" +
                "\t SUPPLEMENTAL LOG DATA (ALL) COLUMNS\n" +
                "   ) ;");
    }
}
