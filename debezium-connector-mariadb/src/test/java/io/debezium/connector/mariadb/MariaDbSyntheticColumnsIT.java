/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.mariadb;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Path;
import java.util.List;

import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.debezium.config.Configuration;
import io.debezium.connector.binlog.AbstractBinlogConnectorIT;
import io.debezium.connector.binlog.BinlogConnectorConfig;
import io.debezium.connector.binlog.BinlogConnectorConfig.SnapshotMode;
import io.debezium.connector.binlog.util.TestHelper;
import io.debezium.connector.binlog.util.UniqueDatabase;
import io.debezium.doc.FixFor;
import io.debezium.util.Testing;

/**
 * Integration test for dbz#1395: MariaDB Connector Fails with Schema Inconsistency on Tables
 * Using Long Unique Constraints (HASH indexes).
 *
 * <p>When a MariaDB InnoDB table has a unique key that exceeds the BTREE index length limit
 * (whether on a regular column or a generated column), MariaDB creates a {@code HASH} index
 * and internally appends a synthetic {@code DB_ROW_HASH_*} {@code BIGINT} column. This synthetic
 * column appears in binlog row events but is not visible via standard JDBC metadata or
 * {@code INFORMATION_SCHEMA.COLUMNS}. This test verifies that Debezium detects {@code HASH} unique
 * indexes via {@code INFORMATION_SCHEMA.STATISTICS} and:
 * <ol>
 *   <li>Processes binlog events without failing on a schema/row column-count mismatch.</li>
 *   <li>Excludes the synthetic {@code DB_ROW_HASH_*} column from the emitted Kafka record schema and payload.</li>
 * </ol>
 *
 * @author Debezium Authors
 */
public class MariaDbSyntheticColumnsIT extends AbstractBinlogConnectorIT<MariaDbConnector>
        implements MariaDbCommon {

    private static final Path SCHEMA_HISTORY_PATH = Testing.Files
            .createTestingPath("file-schema-history-synthetic-cols.txt")
            .toAbsolutePath();

    private final UniqueDatabase DATABASE = TestHelper
            .getUniqueDatabase("syntheticcols", "mariadb_synthetic_column_test")
            .withDbHistoryPath(SCHEMA_HISTORY_PATH);

    @BeforeEach
    public void beforeEach() {
        stopConnector();
        DATABASE.createAndInitialize();
        initializeConnectorTestFramework();
        Testing.Files.delete(SCHEMA_HISTORY_PATH);
    }

    @AfterEach
    public void afterEach() {
        try {
            stopConnector();
        }
        finally {
            Testing.Files.delete(SCHEMA_HISTORY_PATH);
        }
    }

    /**
     * Tests that when streaming changes from tables with long unique constraints that MariaDB
     * implements using HASH indexes (both regular and virtual generated columns), Debezium:
     * <ul>
     *   <li>Processes INSERT events without throwing a schema/row length mismatch error.</li>
     *   <li>Emits Kafka records containing only the real application columns.</li>
     *   <li>Excludes the synthetic internal {@code DB_ROW_HASH_*} column from the payload.</li>
     * </ul>
     */
    @Test
    @FixFor("dbz#1395")
    public void shouldExcludeSyntheticDbRowHashColumnAndNotFail() throws Exception {
        Configuration config = DATABASE.defaultConfig()
                .with(BinlogConnectorConfig.SNAPSHOT_MODE, SnapshotMode.INITIAL)
                .with(BinlogConnectorConfig.TABLE_INCLUDE_LIST,
                        DATABASE.qualifiedTableName("dbz1395_long_unique") + ","
                                + DATABASE.qualifiedTableName("dbz1395_generated_unique"))
                .with(BinlogConnectorConfig.INCLUDE_SCHEMA_CHANGES, false)
                .build();

        start(getConnectorClass(), config);
        assertConnectorIsRunning();
        waitForSnapshotToBeCompleted(getConnectorName(), DATABASE.getServerName());

        // Stream inserts to both tables to verify binlog handling does not fail due to DB_ROW_HASH.
        executeStatements(DATABASE.getDatabaseName(),
                "INSERT INTO dbz1395_long_unique (id, token) VALUES ('1', 'token1')",
                "INSERT INTO dbz1395_generated_unique (id, text_val) VALUES (1, 'hello')");

        SourceRecords sourceRecords = consumeRecordsByTopic(2);

        List<SourceRecord> longUniqueRecords = sourceRecords.recordsForTopic(DATABASE.topicForTable("dbz1395_long_unique"));
        assertThat(longUniqueRecords)
                .describedAs("Expected 1 CDC record for dbz1395_long_unique")
                .hasSize(1);

        Struct longUniqueAfter = ((Struct) longUniqueRecords.get(0).value()).getStruct("after");
        assertThat(longUniqueAfter.schema().field("id")).isNotNull();
        assertThat(longUniqueAfter.schema().field("token")).isNotNull();
        assertThat(longUniqueAfter.getString("id")).isEqualTo("1");
        assertThat(longUniqueAfter.getString("token")).isEqualTo("token1");
        assertThat(longUniqueAfter.schema().fields().stream().anyMatch(f -> f.name().startsWith("DB_ROW_HASH")))
                .describedAs("synthetic DB_ROW_HASH column should be excluded from dbz1395_long_unique payload")
                .isFalse();

        List<SourceRecord> generatedUniqueRecords = sourceRecords.recordsForTopic(DATABASE.topicForTable("dbz1395_generated_unique"));
        assertThat(generatedUniqueRecords)
                .describedAs("Expected 1 CDC record for dbz1395_generated_unique")
                .hasSize(1);

        Struct generatedAfter = ((Struct) generatedUniqueRecords.get(0).value()).getStruct("after");
        assertThat(generatedAfter.schema().field("id")).isNotNull();
        assertThat(generatedAfter.schema().field("text_val")).isNotNull();
        assertThat(generatedAfter.schema().field("v_col")).isNotNull();
        assertThat(generatedAfter.getInt32("id")).isEqualTo(1);
        assertThat(generatedAfter.getString("text_val")).isEqualTo("hello");
        assertThat(generatedAfter.getString("v_col")).isEqualTo("HELLO");
        assertThat(generatedAfter.schema().fields().stream().anyMatch(f -> f.name().startsWith("DB_ROW_HASH")))
                .describedAs("synthetic DB_ROW_HASH column should be excluded from dbz1395_generated_unique payload")
                .isFalse();
    }

    @Test
    @FixFor("dbz#1395")
    public void shouldHandleAddColumnOnTableWithHashUniqueIndex() throws Exception {
        Configuration config = DATABASE.defaultConfig()
                .with(BinlogConnectorConfig.SNAPSHOT_MODE, SnapshotMode.INITIAL)
                .with(BinlogConnectorConfig.TABLE_INCLUDE_LIST, DATABASE.qualifiedTableName("dbz1395_long_unique"))
                .with(BinlogConnectorConfig.INCLUDE_SCHEMA_CHANGES, false)
                .build();

        start(getConnectorClass(), config);
        assertConnectorIsRunning();
        waitForSnapshotToBeCompleted(getConnectorName(), DATABASE.getServerName());

        executeStatements(DATABASE.getDatabaseName(),
                "ALTER TABLE dbz1395_long_unique ADD COLUMN extra VARCHAR(50)",
                "INSERT INTO dbz1395_long_unique (id, token, extra) VALUES ('2', 'token2', 'extra_val')");

        List<SourceRecord> records = consumeRecordsByTopic(1).recordsForTopic(DATABASE.topicForTable("dbz1395_long_unique"));
        assertThat(records).hasSize(1);

        Struct after = ((Struct) records.get(0).value()).getStruct("after");
        assertThat(after.getString("id")).isEqualTo("2");
        assertThat(after.getString("token")).isEqualTo("token2");
        assertThat(after.getString("extra")).isEqualTo("extra_val");
        assertThat(after.schema().fields().stream().anyMatch(f -> f.name().startsWith("DB_ROW_HASH"))).isFalse();
    }
}
