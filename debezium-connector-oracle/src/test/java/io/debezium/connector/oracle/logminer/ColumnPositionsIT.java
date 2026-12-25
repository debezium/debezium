/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer;

import static io.debezium.data.Envelope.FieldName.AFTER;
import static io.debezium.data.Envelope.FieldName.BEFORE;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.debezium.config.Configuration;
import io.debezium.connector.oracle.OracleConnection;
import io.debezium.connector.oracle.OracleConnector;
import io.debezium.connector.oracle.OracleConnectorConfig;
import io.debezium.connector.oracle.junit.SkipWhenAdapterNameIsNot;
import io.debezium.connector.oracle.util.TestHelper;
import io.debezium.doc.FixFor;
import io.debezium.document.Array;
import io.debezium.document.Document;
import io.debezium.document.DocumentReader;
import io.debezium.embedded.async.AbstractAsyncEngineConnectorTest;
import io.debezium.util.IoUtil;
import io.debezium.util.Testing;

/**
 * Integration tests for the row data positions of columns, which LogMiner names the columns of a row by when its
 * data dictionary does not describe the row, see {@link io.debezium.connector.oracle.relational.OracleColumn#segmentColumnId()}.
 * <p>
 * A row is mined with a dictionary that does not describe it when a change is made without committing and a DDL
 * statement then changes the table, because the DDL commits the change before the table changes.
 *
 * @author Chris Cranford
 */
@SkipWhenAdapterNameIsNot(value = SkipWhenAdapterNameIsNot.AdapterName.ANY_LOGMINER)
public class ColumnPositionsIT extends AbstractAsyncEngineConnectorTest {

    private static final String TABLE = "DBZ1283";
    private static final String HIDDEN_KEY = "#hidden";

    private OracleConnection connection;

    @BeforeEach
    void beforeEach() throws Exception {
        connection = TestHelper.testConnection();
        TestHelper.dropTable(connection, TABLE);

        setConsumeTimeout(TestHelper.defaultMessageConsumerPollTimeout(), TimeUnit.SECONDS);
        initializeConnectorTestFramework();
        Testing.Files.delete(TestHelper.SCHEMA_HISTORY_PATH);
    }

    @AfterEach
    void afterEach() throws Exception {
        stopConnector();
        if (connection != null) {
            TestHelper.dropTable(connection, TABLE);
            connection.close();
        }
    }

    @Test
    @FixFor("debezium/dbz#1283")
    public void shouldReadColumnPositionsOfColumnMadeVisibleAgain() throws Exception {
        createTableWithColumnMadeVisibleAgain();

        start(OracleConnector.class, config().build());
        assertConnectorIsRunning();
        waitForStreamingRunning(TestHelper.CONNECTOR_NAME, TestHelper.SERVER_NAME);

        // A comes after B in the table, but keeps its place in the row data
        assertThat(columnPositions()).containsExactly(Map.entry("ID", 1), Map.entry("B", 3), Map.entry("A", 2));
    }

    @Test
    @FixFor("debezium/dbz#1283")
    public void shouldMapColumnsByPositionWhenDictionaryDoesNotDescribeRow() throws Exception {
        createTableWithColumnMadeVisibleAgain();

        start(OracleConnector.class, hybridConfig().build());
        assertConnectorIsRunning();
        waitForStreamingRunning(TestHelper.CONNECTOR_NAME, TestHelper.SERVER_NAME);

        connection.executeWithoutCommitting("INSERT INTO dbz1283 (id, a, b) VALUES (1, 'a', 'b')");
        connection.execute("ALTER TABLE dbz1283 ADD z VARCHAR2(10)");

        final Struct after = after(consumeTableRecords(1).get(0));
        assertThat(after.get("ID")).isEqualTo(1);
        assertThat(after.get("A")).isEqualTo("a");
        assertThat(after.get("B")).isEqualTo("b");
    }

    @Test
    @FixFor({ "debezium/dbz#1283", "debezium/dbz#1348" })
    public void shouldStreamRowsOfTableWithColumnAddedWithDefault() throws Exception {
        createTableWithRow();

        start(OracleConnector.class, hybridConfig().build());
        assertConnectorIsRunning();
        waitForStreamingRunning(TestHelper.CONNECTOR_NAME, TestHelper.SERVER_NAME);

        // Oracle keeps the default for the existing row in a hidden column, which takes position 3
        connection.execute("ALTER TABLE dbz1283 ADD n VARCHAR2(30) DEFAULT 'dflt'");
        waitForColumnPositions(Map.of("ID", 1, "A", 2, "N", 4, HIDDEN_KEY + "3", 3));

        connection.executeWithoutCommitting("INSERT INTO dbz1283 (id, a, n) VALUES (2, 'a2', 'n2')");
        connection.executeWithoutCommitting("UPDATE dbz1283 SET a = 'a1' WHERE id = 1");
        connection.execute("ALTER TABLE dbz1283 ADD z VARCHAR2(10)");

        final List<SourceRecord> records = consumeTableRecords(2);
        Struct after = after(records.get(0));
        assertThat(after.get("ID")).isEqualTo(2);
        assertThat(after.get("A")).isEqualTo("a2");
        assertThat(after.get("N")).isEqualTo("n2");

        assertThat(before(records.get(1)).get("N")).isEqualTo("dflt");
        after = after(records.get(1));
        assertThat(after.get("ID")).isEqualTo(1);
        assertThat(after.get("A")).isEqualTo("a1");
        assertThat(after.get("N")).isEqualTo("dflt");

        // The positions are recovered from the schema history after a restart
        stopConnector();
        connection.executeWithoutCommitting("INSERT INTO dbz1283 (id, a, n, z) VALUES (3, 'a3', 'n3', 'z3')");
        connection.execute("ALTER TABLE dbz1283 ADD y VARCHAR2(10)");

        start(OracleConnector.class, hybridConfig().build());
        assertConnectorIsRunning();
        waitForStreamingRunning(TestHelper.CONNECTOR_NAME, TestHelper.SERVER_NAME);

        after = after(consumeTableRecords(1).get(0));
        assertThat(after.get("ID")).isEqualTo(3);
        assertThat(after.get("N")).isEqualTo("n3");
        assertThat(after.get("Z")).isEqualTo("z3");
    }

    @Test
    @FixFor({ "debezium/dbz#1283", "debezium/dbz#1348" })
    public void shouldStreamRowsAfterColumnWithDefaultIsDroppedAndAddedAgain() throws Exception {
        createTableWithRow();

        start(OracleConnector.class, hybridConfig().build());
        assertConnectorIsRunning();
        waitForStreamingRunning(TestHelper.CONNECTOR_NAME, TestHelper.SERVER_NAME);

        connection.execute("ALTER TABLE dbz1283 ADD n VARCHAR2(30) DEFAULT 'dflt'");
        connection.execute("ALTER TABLE dbz1283 ADD p VARCHAR2(30)");
        // Dropping N also drops its hidden column, which renumbers P
        connection.execute("ALTER TABLE dbz1283 DROP COLUMN n");
        waitForColumnPositions(Map.of("ID", 1, "A", 2, "P", 3));

        connection.execute("ALTER TABLE dbz1283 ADD n VARCHAR2(30) DEFAULT 'again'");
        waitForColumnPositions(Map.of("ID", 1, "A", 2, "P", 3, "N", 5, HIDDEN_KEY + "4", 4));

        connection.executeWithoutCommitting("INSERT INTO dbz1283 (id, a, p, n) VALUES (2, 'a2', 'p2', 'n2')");
        connection.execute("ALTER TABLE dbz1283 ADD z VARCHAR2(10)");

        final Struct after = after(consumeTableRecords(1).get(0));
        assertThat(after.get("ID")).isEqualTo(2);
        assertThat(after.get("A")).isEqualTo("a2");
        assertThat(after.get("P")).isEqualTo("p2");
        assertThat(after.get("N")).isEqualTo("n2");
    }

    @Test
    @FixFor({ "debezium/dbz#1283", "debezium/dbz#1599" })
    public void shouldStreamRowsOfTableWithColumnAddedWithDefaultAndExcludedColumn() throws Exception {
        createTableWithRow();

        start(OracleConnector.class, hybridConfig().with(OracleConnectorConfig.COLUMN_EXCLUDE_LIST, "DEBEZIUM\\.DBZ1283\\.A").build());
        assertConnectorIsRunning();
        waitForStreamingRunning(TestHelper.CONNECTOR_NAME, TestHelper.SERVER_NAME);

        connection.execute("ALTER TABLE dbz1283 ADD n VARCHAR2(30) DEFAULT 'dflt'");
        waitForColumnPositions(Map.of("ID", 1, "A", 2, "N", 4, HIDDEN_KEY + "3", 3));

        connection.executeWithoutCommitting("INSERT INTO dbz1283 (id, a, n) VALUES (2, 'a2', 'n2')");
        connection.execute("ALTER TABLE dbz1283 ADD z VARCHAR2(10)");

        final Struct after = after(consumeTableRecords(1).get(0));
        assertThat(after.get("ID")).isEqualTo(2);
        assertThat(after.get("N")).isEqualTo("n2");
        assertThat(after.schema().field("A")).isNull();
    }

    @Test
    @FixFor("debezium/dbz#1283")
    public void shouldClearColumnPositionsWhenSchemaChangeIsNotApplied() throws Exception {
        connection.execute("CREATE TABLE dbz1283 (id NUMBER(9) PRIMARY KEY, a VARCHAR2(10), b VARCHAR2(10))");
        TestHelper.streamTable(connection, TABLE);

        // The schema changes of the test user are not applied, but its changes to SYS.COL$ are still mined
        start(OracleConnector.class, config()
                .with(OracleConnectorConfig.LOG_MINING_SCHEMA_CHANGES_USERNAME_EXCLUDE_LIST, TestHelper.SCHEMA_USER)
                .build());
        assertConnectorIsRunning();
        waitForStreamingRunning(TestHelper.CONNECTOR_NAME, TestHelper.SERVER_NAME);
        assertThat(columnPositions()).containsExactly(Map.entry("ID", 1), Map.entry("A", 2), Map.entry("B", 3));

        // Dropping A renumbers B, which the connector cannot apply without the schema change
        connection.execute("ALTER TABLE dbz1283 DROP COLUMN a");

        Awaitility.await()
                .atMost(TestHelper.defaultMessageConsumerPollTimeout(), TimeUnit.SECONDS)
                .until(() -> columnPositions().values().stream().allMatch(Objects::isNull));
        assertThat(columnPositions()).containsOnlyKeys("ID", "A", "B");
        assertConnectorIsRunning();
    }

    private void createTableWithColumnMadeVisibleAgain() throws Exception {
        connection.execute("CREATE TABLE dbz1283 (id NUMBER(9) PRIMARY KEY, a VARCHAR2(10), b VARCHAR2(10))");
        connection.execute("ALTER TABLE dbz1283 MODIFY a INVISIBLE");
        connection.execute("ALTER TABLE dbz1283 MODIFY a VISIBLE");
        TestHelper.streamTable(connection, TABLE);
    }

    private void createTableWithRow() throws Exception {
        connection.execute("CREATE TABLE dbz1283 (id NUMBER(9) PRIMARY KEY, a VARCHAR2(10))");
        TestHelper.streamTable(connection, TABLE);
        connection.execute("INSERT INTO dbz1283 (id, a) VALUES (1, 'a')");
    }

    private static Configuration.Builder config() {
        return TestHelper.defaultConfig()
                .with(OracleConnectorConfig.TABLE_INCLUDE_LIST, "DEBEZIUM\\.DBZ1283")
                .with(OracleConnectorConfig.SNAPSHOT_MODE, OracleConnectorConfig.SnapshotMode.NO_DATA);
    }

    private static Configuration.Builder hybridConfig() {
        return config().with(OracleConnectorConfig.LOG_MINING_STRATEGY, OracleConnectorConfig.LogMiningStrategy.HYBRID.getValue());
    }

    private List<SourceRecord> consumeTableRecords(int count) throws InterruptedException {
        final List<SourceRecord> records = consumeRecordsByTopic(count).recordsForTopic("server1.DEBEZIUM." + TABLE);
        assertThat(records).hasSize(count);
        return records;
    }

    private static Struct before(SourceRecord record) {
        return ((Struct) record.value()).getStruct(BEFORE);
    }

    private static Struct after(SourceRecord record) {
        return ((Struct) record.value()).getStruct(AFTER);
    }

    private void waitForColumnPositions(Map<String, Integer> expected) {
        Awaitility.await()
                .atMost(TestHelper.defaultMessageConsumerPollTimeout(), TimeUnit.SECONDS)
                .until(() -> expected.equals(columnPositions()));
    }

    /**
     * Reads the row data positions of the table's columns, in column order, from the last schema history record of the
     * table, with its hidden positions under {@link #HIDDEN_KEY} followed by the position.
     */
    private static Map<String, Integer> columnPositions() {
        final List<String> lines = new ArrayList<>();
        try {
            IoUtil.readLines(TestHelper.SCHEMA_HISTORY_PATH, lines::add);
        }
        catch (IOException e) {
            throw new IllegalStateException("Failed to read the schema history", e);
        }

        Document table = null;
        for (String line : lines) {
            final Array tableChanges = readDocument(line).getArray("tableChanges");
            if (tableChanges != null) {
                for (Array.Entry change : tableChanges) {
                    final Document changeDocument = change.getValue().asDocument();
                    if (changeDocument.getString("id").endsWith("\"" + TABLE + "\"")) {
                        table = changeDocument.getDocument("table");
                    }
                }
            }
        }

        final Map<String, Integer> positions = new LinkedHashMap<>();
        if (table != null) {
            for (Array.Entry column : table.getArray("columns")) {
                final Document columnDocument = column.getValue().asDocument();
                final Document oracle = columnDocument.getDocument("oracle");
                positions.put(columnDocument.getString("name"), oracle == null ? null : oracle.getInteger("segmentColumnId"));
            }
            final Document oracle = table.getDocument("oracle");
            if (oracle != null && oracle.getArray("hiddenSegmentColumnIds") != null) {
                for (Array.Entry hidden : oracle.getArray("hiddenSegmentColumnIds")) {
                    final int id = hidden.getValue().asInteger();
                    positions.put(HIDDEN_KEY + id, id);
                }
            }
        }
        return positions;
    }

    private static Document readDocument(String line) {
        try {
            return DocumentReader.defaultReader().read(line);
        }
        catch (IOException e) {
            throw new IllegalStateException("Failed to read the schema history record: " + line, e);
        }
    }
}
