/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.jdbc.integration.postgres;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ArgumentsSource;

import io.debezium.connector.jdbc.JdbcKafkaSinkRecord;
import io.debezium.connector.jdbc.JdbcSinkConnectorConfig;
import io.debezium.connector.jdbc.integration.AbstractJdbcSinkTest;
import io.debezium.connector.jdbc.junit.TestHelper;
import io.debezium.connector.jdbc.junit.jupiter.PostgresSinkDatabaseContextProvider;
import io.debezium.connector.jdbc.junit.jupiter.Sink;
import io.debezium.connector.jdbc.junit.jupiter.SinkRecordFactoryArgumentsProvider;
import io.debezium.connector.jdbc.util.SinkRecordFactory;
import io.debezium.doc.FixFor;
import io.debezium.sink.SinkConnectorConfig.BufferMode;

/**
 * Tests UNNEST behavior with duplicate primary keys for each buffer mode.
 * <p>
 * An UNNEST upsert is always a single SQL statement, and PostgreSQL rejects a single
 * {@code INSERT ... ON CONFLICT DO UPDATE} statement that affects the same row twice. The buffer
 * prevents that from happening:
 * <ul>
 *     <li>{@code deduplication}: events with the same key are collapsed within a batch (last write wins)</li>
 *     <li>{@code passthrough}: all events are preserved, and batches are split at duplicate-key boundaries</li>
 * </ul>
 * Either way, no batch handed to the writer contains the same key twice, with or without UNNEST.
 *
 * @author Gaurav Miglani
 */
@Tag("all")
@Tag("it")
@Tag("it-postgresql")
@ExtendWith(PostgresSinkDatabaseContextProvider.class)
public class JdbcSinkUnnestBehaviorIT extends AbstractJdbcSinkTest {

    public JdbcSinkUnnestBehaviorIT(Sink sink) {
        super(sink);
    }

    @ParameterizedTest
    @ArgumentsSource(SinkRecordFactoryArgumentsProvider.class)
    @FixFor("DBZ-1525")
    public void testUpsertWithDeduplicationBufferAndStandardBatching(SinkRecordFactory factory) {
        assertUpsertWithDuplicateKeyWritesUniqueRows(factory, BufferMode.DEDUPLICATION, false);
    }

    @ParameterizedTest
    @ArgumentsSource(SinkRecordFactoryArgumentsProvider.class)
    @FixFor("DBZ-1525")
    public void testUpsertWithDeduplicationBufferAndUnnestOptimization(SinkRecordFactory factory) {
        assertUpsertWithDuplicateKeyWritesUniqueRows(factory, BufferMode.DEDUPLICATION, true);
    }

    @ParameterizedTest
    @ArgumentsSource(SinkRecordFactoryArgumentsProvider.class)
    @FixFor("DBZ-1525")
    public void testUpsertWithPassthroughBufferAndStandardBatching(SinkRecordFactory factory) {
        assertUpsertWithDuplicateKeyWritesUniqueRows(factory, BufferMode.PASSTHROUGH, false);
    }

    @ParameterizedTest
    @ArgumentsSource(SinkRecordFactoryArgumentsProvider.class)
    @FixFor("DBZ-1525")
    public void testUpsertWithPassthroughBufferAndUnnestOptimization(SinkRecordFactory factory) {
        assertUpsertWithDuplicateKeyWritesUniqueRows(factory, BufferMode.PASSTHROUGH, true);
    }

    private void assertUpsertWithDuplicateKeyWritesUniqueRows(SinkRecordFactory factory, BufferMode bufferMode, boolean unnest) {
        final Map<String, String> properties = getDefaultSinkConfig();
        properties.put(JdbcSinkConnectorConfig.SCHEMA_EVOLUTION, JdbcSinkConnectorConfig.SchemaEvolutionMode.BASIC.getValue());
        properties.put(JdbcSinkConnectorConfig.PRIMARY_KEY_MODE, JdbcSinkConnectorConfig.PrimaryKeyMode.RECORD_VALUE.getValue());
        properties.put(JdbcSinkConnectorConfig.PRIMARY_KEY_FIELDS, "id");
        properties.put(JdbcSinkConnectorConfig.INSERT_MODE, JdbcSinkConnectorConfig.InsertMode.UPSERT.getValue());
        properties.put(JdbcSinkConnectorConfig.BUFFER_MODE, bufferMode.getValue());
        properties.put(JdbcSinkConnectorConfig.POSTGRES_UNNEST_INSERT, Boolean.toString(unnest));

        startSinkConnector(properties);
        assertSinkConnectorIsRunning();

        final String tableName = randomTableName();
        final String topicName = topicName("server1", "schema", tableName);

        final var config = getConfig(properties);
        // Create 3 records with duplicate key "1"
        final JdbcKafkaSinkRecord record1 = factory.createRecord(topicName, (byte) 1, config);
        final JdbcKafkaSinkRecord record2 = factory.createRecord(topicName, (byte) 1, config); // duplicate!
        final JdbcKafkaSinkRecord record3 = factory.createRecord(topicName, (byte) 2, config);

        // Pass all records in one call to ensure proper batching
        consume(List.of(record1, record2, record3));

        final var tableAssert = TestHelper.assertTable(assertDbConnection(), destinationTableName(record1));
        tableAssert.exists().hasNumberOfRows(2);
    }
}
