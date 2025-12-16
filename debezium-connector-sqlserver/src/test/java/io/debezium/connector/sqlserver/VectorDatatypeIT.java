/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.sqlserver;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.sql.SQLException;
import java.util.List;

import org.apache.kafka.connect.data.Struct;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import io.debezium.config.Configuration;
import io.debezium.connector.sqlserver.SqlServerConnectorConfig.SnapshotMode;
import io.debezium.connector.sqlserver.util.TestHelper;
import io.debezium.doc.FixFor;
import io.debezium.embedded.async.AbstractAsyncEngineConnectorTest;
import io.debezium.util.Testing;

/**
 * Integration test to verify support for VECTOR datatype in SQL Server.
 *
 * @author Jiri Pechanec
 */
public class VectorDatatypeIT extends AbstractAsyncEngineConnectorTest {

    private SqlServerConnection connection;

    @AfterEach
    public void after() throws SQLException {
        if (connection != null) {
            connection.close();
        }
    }

    @Test
    @FixFor("dbz#1208")
    public void floatVector() throws Exception {
        TestHelper.createTestDatabase();
        connection = TestHelper.testConnection();

        initializeConnectorTestFramework();
        Testing.Files.delete(TestHelper.SCHEMA_HISTORY_PATH);

        final Configuration config = TestHelper.defaultConfig()
                .with(SqlServerConnectorConfig.SNAPSHOT_MODE, SnapshotMode.INITIAL)
                .build();

        final var c = connection.connection();
        c.setAutoCommit(true);
        c.createStatement().execute("ALTER DATABASE SCOPED CONFIGURATION SET PREVIEW_FEATURES = ON");
        c.setAutoCommit(false);

        connection.execute(
                "CREATE TABLE vector_table (id int primary key, f32 VECTOR(3) NOT NULL, f16 VECTOR(3, float16) NOT NULL)",
                "INSERT INTO vector_table (id, f32, f16) VALUES (1, '[0.1, 2, 30]', '[0.1, 2, 30]')");

        TestHelper.enableTableCdc(connection, "vector_table");
        start(SqlServerConnector.class, config);
        assertConnectorIsRunning();

        final var actualRecords = consumeRecordsByTopic(1, false);
        var vectorRecords = actualRecords.recordsForTopic("server1.testDB1.dbo.vector_table");
        assertEquals(1, vectorRecords.size());
        final var rec1 = vectorRecords.get(0);
        final Struct after = ((Struct) rec1.value()).getStruct("after");
        assertEquals(1, after.getInt32("id").intValue());

        // The float32 base type maps to FloatVector and round-trips exactly.
        assertEquals(List.of(0.1f, 2.0f, 30.0f), after.get("f32"));
        assertEquals("io.debezium.data.FloatVector", after.schema().field("f32").schema().name());

        // The float16 base type also maps to FloatVector. The 0.1 element loses precision in half precision.
        @SuppressWarnings("unchecked")
        final List<Float> f16 = (List<Float>) after.get("f16");
        assertEquals(3, f16.size());
        assertEquals(0.1f, f16.get(0), 0.001f);
        assertEquals(2.0f, f16.get(1), 0.0f);
        assertEquals(30.0f, f16.get(2), 0.0f);
        assertEquals("io.debezium.data.FloatVector", after.schema().field("f16").schema().name());

        // The same values must be emitted when read from the change table during streaming.
        connection.execute("INSERT INTO vector_table (id, f32, f16) VALUES (2, '[0.1, 2, 30]', '[0.1, 2, 30]')");
        final var streamingRecords = consumeRecordsByTopic(1, false).recordsForTopic("server1.testDB1.dbo.vector_table");
        assertEquals(1, streamingRecords.size());
        final Struct streamingAfter = ((Struct) streamingRecords.get(0).value()).getStruct("after");
        assertEquals(2, streamingAfter.getInt32("id").intValue());
        assertEquals(List.of(0.1f, 2.0f, 30.0f), streamingAfter.get("f32"));
    }
}
