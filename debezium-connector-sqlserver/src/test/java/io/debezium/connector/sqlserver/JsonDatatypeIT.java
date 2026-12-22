/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.sqlserver;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.SQLException;
import java.util.List;

import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.debezium.config.Configuration;
import io.debezium.connector.sqlserver.SqlServerConnectorConfig.SnapshotMode;
import io.debezium.connector.sqlserver.util.TestHelper;
import io.debezium.data.Envelope;
import io.debezium.doc.FixFor;
import io.debezium.embedded.async.AbstractAsyncEngineConnectorTest;
import io.debezium.junit.EqualityCheck;
import io.debezium.junit.SkipWhenDatabaseVersion;
import io.debezium.relational.RelationalDatabaseConnectorConfig;
import io.debezium.util.Testing;

/**
 * Integration tests for the native JSON data type introduced in SQL Server 2025.
 */
@SkipWhenDatabaseVersion(check = EqualityCheck.LESS_THAN, major = 17, reason = "Native JSON is not supported before SQL Server 2025 (v17)")
public class JsonDatatypeIT extends AbstractAsyncEngineConnectorTest {

    private static final String TABLE = "json_table";

    private SqlServerConnection connection;

    @BeforeEach
    public void before() throws SQLException {
        TestHelper.createTestDatabase();
        connection = TestHelper.testConnection();
        initializeConnectorTestFramework();
        Testing.Files.delete(TestHelper.SCHEMA_HISTORY_PATH);
    }

    @AfterEach
    public void after() throws SQLException {
        stopConnector();
        if (connection != null) {
            connection.close();
        }
    }

    @Test
    @FixFor("debezium/dbz#3320")
    void shouldEmitJsonColumnInSnapshotAndStreaming() throws Exception {
        connection.execute(
                "CREATE TABLE json_table (id INT PRIMARY KEY, doc JSON NULL)",
                "INSERT INTO json_table (id, doc) VALUES (1, N'{\"stage\":\"snapshot\",\"name\":\"Zoë\"}')");
        TestHelper.enableTableCdc(connection, TABLE);

        start(SqlServerConnector.class, config());
        assertConnectorIsRunning();

        final var snapshotAfter = after(consumeJsonTable(1).get(0));
        assertThat(snapshotAfter.schema().field("doc").schema().name()).isEqualTo("io.debezium.data.Json");
        assertThat(snapshotAfter.getString("doc")).isEqualTo("{\"stage\":\"snapshot\",\"name\":\"Zoë\"}");

        // The value read from the change table during streaming goes through the same converter
        TestHelper.waitForStreamingStarted();
        connection.execute("INSERT INTO json_table (id, doc) VALUES (2, '{\"stage\":\"stream\"}')");
        final var streamingAfter = after(consumeJsonTable(1).get(0));
        assertThat(streamingAfter.schema().field("doc").schema().name()).isEqualTo("io.debezium.data.Json");
        assertThat(streamingAfter.getString("doc")).isEqualTo("{\"stage\":\"stream\"}");
    }

    @Test
    @FixFor("debezium/dbz#3320")
    void shouldEmitJsonColumnAfterRestartFromHistoryRecordedBeforeJsonSupport() throws Exception {
        connection.execute(
                "CREATE TABLE json_table (id INT PRIMARY KEY, doc JSON NULL)",
                "INSERT INTO json_table (id, doc) VALUES (1, '{\"stage\":\"snapshot\"}')");
        TestHelper.enableTableCdc(connection, TABLE);

        start(SqlServerConnector.class, config());
        assertConnectorIsRunning();
        consumeJsonTable(1);
        TestHelper.waitForStreamingStarted();
        stopConnector();

        // Earlier connector versions stored the column with the type code reported by the driver's
        // table metadata, GEOMETRY (-157), instead of JSON (-159)
        final var history = java.nio.file.Files.readString(TestHelper.SCHEMA_HISTORY_PATH);
        assertThat(history).contains("\"jdbcType\":-159");
        java.nio.file.Files.writeString(TestHelper.SCHEMA_HISTORY_PATH, history.replace("\"jdbcType\":-159", "\"jdbcType\":-157"));

        start(SqlServerConnector.class, config());
        assertConnectorIsRunning();
        TestHelper.waitForStreamingStarted();

        connection.execute("INSERT INTO json_table (id, doc) VALUES (2, '{\"stage\":\"stream\"}')");
        final var streamingAfter = after(consumeJsonTable(1).get(0));
        assertThat(streamingAfter.schema().field("doc").schema().name()).isEqualTo("io.debezium.data.Json");
        assertThat(streamingAfter.getString("doc")).isEqualTo("{\"stage\":\"stream\"}");
    }

    @Test
    @FixFor("debezium/dbz#3320")
    void shouldEmitPlaceholderInBeforeForJsonColumnUntouchedByUpdate() throws Exception {
        connection.execute(
                "CREATE TABLE json_table (id INT PRIMARY KEY, status VARCHAR(20), doc JSON NULL, required_doc JSON NOT NULL)",
                "INSERT INTO json_table (id, status, doc, required_doc) VALUES (1, 'new', '{\"a\":1}', '{\"b\":1}')");
        TestHelper.enableTableCdc(connection, TABLE);

        start(SqlServerConnector.class, config());
        assertConnectorIsRunning();
        consumeJsonTable(1);
        TestHelper.waitForStreamingStarted();

        connection.execute("UPDATE json_table SET status = 'paid' WHERE id = 1");
        final var update = consumeJsonTable(1).get(0);

        // SQL Server records a null before image for a JSON column the update did not touch, even if it is NOT NULL
        final var before = ((Struct) update.value()).getStruct(Envelope.FieldName.BEFORE);
        assertThat(before.getString("doc")).isEqualTo(RelationalDatabaseConnectorConfig.DEFAULT_UNAVAILABLE_VALUE_PLACEHOLDER);
        assertThat(before.getString("required_doc")).isEqualTo(RelationalDatabaseConnectorConfig.DEFAULT_UNAVAILABLE_VALUE_PLACEHOLDER);
        assertThat(after(update).getString("doc")).isEqualTo("{\"a\":1}");
        assertThat(after(update).getString("required_doc")).isEqualTo("{\"b\":1}");
    }

    private Configuration config() {
        return TestHelper.defaultConfig()
                .with(SqlServerConnectorConfig.SNAPSHOT_MODE, SnapshotMode.INITIAL)
                .with(SqlServerConnectorConfig.TABLE_INCLUDE_LIST, "dbo." + TABLE)
                .build();
    }

    private List<SourceRecord> consumeJsonTable(int count) throws InterruptedException {
        return consumeRecordsByTopic(count).recordsForTopic(TestHelper.topicName(TestHelper.TEST_DATABASE_1, TABLE));
    }

    private Struct after(SourceRecord record) {
        return (Struct) ((Struct) record.value()).get(Envelope.FieldName.AFTER);
    }
}
