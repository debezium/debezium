/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.binlog;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceConnector;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import io.debezium.config.Configuration;
import io.debezium.connector.binlog.util.BinlogTestConnection;
import io.debezium.connector.binlog.util.TestHelper;
import io.debezium.connector.binlog.util.UniqueDatabase;
import io.debezium.data.Envelope;
import io.debezium.doc.FixFor;
import io.debezium.relational.history.HistoryRecord;
import io.debezium.relational.history.SchemaHistory;

/**
 * @author leosanqing
 */
public abstract class BinlogCreateTableLikeSchemaResolutionIT<C extends SourceConnector>
        extends AbstractBinlogConnectorIT<C> {

    private static final Path SCHEMA_HISTORY_PATH = Files.createTestingPath("file-schema-history-create-table-like.txt")
            .toAbsolutePath();

    private final UniqueDatabase DATABASE = TestHelper.getUniqueDatabase("like_resolution_it", "create_table_like_test")
            .withDbHistoryPath(SCHEMA_HISTORY_PATH);

    private Configuration config;

    private Configuration.Builder configWithCredentials(Configuration.Builder builder) {
        return builder
                .with(BinlogConnectorConfig.USER, System.getProperty("database.user", "snapper"))
                .with(BinlogConnectorConfig.PASSWORD, System.getProperty("database.password", "snapperpass"));
    }

    @BeforeEach
    void beforeEach() {
        stopConnector();
        DATABASE.createAndInitialize();
        initializeConnectorTestFramework();
        Files.delete(SCHEMA_HISTORY_PATH);
    }

    @AfterEach
    void afterEach() {
        try {
            stopConnector();
        }
        finally {
            Files.delete(SCHEMA_HISTORY_PATH);
        }
    }

    @ParameterizedTest(name = "storeOnlyCapturedTablesDdl={0}")
    @ValueSource(booleans = { true, false })
    @FixFor({ "DBZ-248", "debezium/dbz#3375" })
    public void shouldResolveCreateTableLikeWithFilteredReferenceTable(boolean storeOnlyCapturedTablesDdl) throws Exception {
        // Configure connector to capture only shard_* tables (exclude template_table).
        config = configWithCredentials(DATABASE.defaultConfig()
                .with(BinlogConnectorConfig.SNAPSHOT_MODE, BinlogConnectorConfig.SnapshotMode.NO_DATA)
                .with("snapshot.locking.mode", "none")
                .with(BinlogConnectorConfig.TABLE_INCLUDE_LIST, DATABASE.qualifiedTableName("shard_.*"))
                .with(BinlogConnectorConfig.INCLUDE_SCHEMA_CHANGES, false)
                .with(BinlogConnectorConfig.RESOLVE_LIKE_TABLE_SCHEMA, true))
                .with(SchemaHistory.STORE_ONLY_CAPTURED_TABLES_DDL, storeOnlyCapturedTablesDdl)
                .build();

        start(getConnectorClass(), config);
        waitForStreamingRunning(getConnectorName(), DATABASE.getServerName(), getStreamingNamespace());

        // During streaming, cover:
        // 1) uncaptured template_table (missing in cache when true, present in cache when false)
        // 2) captured shard_001 as template (always present in cache)
        // 3) repeating CREATE TABLE IF NOT EXISTS when target shard_002 is already in cache
        try (BinlogTestConnection connection = getTestDatabaseConnection(DATABASE.getDatabaseName())) {
            connection.execute(
                    "CREATE TABLE `shard_002` LIKE `template_table`",
                    "INSERT INTO `shard_002` (`name`, `status`) VALUES ('from_like_table', 2)",
                    "CREATE TABLE `shard_003` LIKE `shard_001`",
                    "INSERT INTO `shard_003` (`name`, `status`) VALUES ('from_captured_template', 3)",
                    "CREATE TABLE IF NOT EXISTS `shard_002` LIKE `template_table`",
                    "INSERT INTO `shard_002` (`name`, `status`) VALUES ('after_if_not_exists', 22)");
        }

        waitForAvailableRecords(10, TimeUnit.SECONDS);
        SourceRecords streamingRecords = consumeRecordsByTopic(3);
        List<SourceRecord> shard002Records = streamingRecords.recordsForTopic(DATABASE.topicForTable("shard_002"));
        assertThat(shard002Records).isNotNull().hasSize(2);

        Struct firstValue = (Struct) shard002Records.get(0).value();
        assertThat(firstValue.getString("op")).isEqualTo(Envelope.Operation.CREATE.code());
        Struct firstAfter = firstValue.getStruct("after");
        assertThat(firstAfter.getString("name")).isEqualTo("from_like_table");
        assertThat(firstAfter.getInt32("status")).isEqualTo(2);

        Struct secondAfter = ((Struct) shard002Records.get(1).value()).getStruct("after");
        assertThat(secondAfter.getString("name")).isEqualTo("after_if_not_exists");
        assertThat(secondAfter.getInt32("status")).isEqualTo(22);

        List<SourceRecord> shard003Records = streamingRecords.recordsForTopic(DATABASE.topicForTable("shard_003"));
        assertThat(shard003Records).isNotNull().hasSize(1);
        Struct shard003After = ((Struct) shard003Records.get(0).value()).getStruct("after");
        assertThat(shard003After.getString("name")).isEqualTo("from_captured_template");
        assertThat(shard003After.getInt32("status")).isEqualTo(3);

        stopConnector();
    }

    @ParameterizedTest(name = "storeOnlyCapturedTablesDdl={0}")
    @ValueSource(booleans = { true, false })
    @FixFor({ "DBZ-248", "debezium/dbz#3375" })
    public void shouldResolveCreateTableLikeWithCrossDatabaseReference(boolean storeOnlyCapturedTablesDdl) throws Exception {
        // Keep the template outside the schema snapshot even when all table DDL is stored.
        UniqueDatabase referenceDatabase = TestHelper.getUniqueDatabase("like_resolution_it", "create_table_like_test");
        referenceDatabase.createAndInitialize();

        config = configWithCredentials(DATABASE.defaultConfig()
                .with(BinlogConnectorConfig.SNAPSHOT_MODE, BinlogConnectorConfig.SnapshotMode.NO_DATA)
                .with("snapshot.locking.mode", "none")
                .with(BinlogConnectorConfig.TABLE_INCLUDE_LIST, DATABASE.qualifiedTableName("shard_.*"))
                .with(BinlogConnectorConfig.INCLUDE_SCHEMA_CHANGES, false)
                .with(BinlogConnectorConfig.RESOLVE_LIKE_TABLE_SCHEMA, true))
                .with(BinlogConnectorConfig.STORE_ONLY_CAPTURED_DATABASES_DDL, true)
                .with(SchemaHistory.STORE_ONLY_CAPTURED_TABLES_DDL, storeOnlyCapturedTablesDdl)
                .build();

        start(getConnectorClass(), config);
        waitForStreamingRunning(getConnectorName(), DATABASE.getServerName(), getStreamingNamespace());

        String qualifiedRef = "`" + referenceDatabase.getDatabaseName() + "`.`template_table`";
        try (BinlogTestConnection connection = getTestDatabaseConnection(DATABASE.getDatabaseName())) {
            connection.execute(
                    "CREATE TABLE `shard_004` LIKE " + qualifiedRef,
                    "INSERT INTO `shard_004` (`name`, `status`) VALUES ('cross_db_ref', 4)");
        }

        // Should capture the INSERT because schema was resolved
        waitForAvailableRecords(10, TimeUnit.SECONDS);
        SourceRecords streamingRecords = consumeRecordsByTopic(1);
        List<SourceRecord> shard004Records = streamingRecords.recordsForTopic(DATABASE.topicForTable("shard_004"));
        assertThat(shard004Records).isNotNull().hasSize(1);

        Struct value = (Struct) shard004Records.get(0).value();
        assertThat(value.getString("op")).isEqualTo(Envelope.Operation.CREATE.code());

        Struct after = value.getStruct("after");
        assertThat(after.getString("name")).isEqualTo("cross_db_ref");
        assertThat(after.getInt32("status")).isEqualTo(4);

        stopConnector();
    }

    @Test
    @FixFor("debezium/dbz#3375")
    public void shouldPreserveDatabaseDdlAndHandleRuntimeTemplateWithSchemaChanges() throws Exception {
        UniqueDatabase referenceDatabase = TestHelper.getUniqueDatabase("like_resolution_schema_it", "create_table_like_test");
        referenceDatabase.createAndInitialize();

        config = configWithCredentials(DATABASE.defaultConfig()
                .with(BinlogConnectorConfig.SNAPSHOT_MODE, BinlogConnectorConfig.SnapshotMode.NO_DATA)
                .with("snapshot.locking.mode", "none")
                .with(BinlogConnectorConfig.TABLE_INCLUDE_LIST, DATABASE.qualifiedTableName("shard_.*"))
                .with(BinlogConnectorConfig.INCLUDE_SCHEMA_CHANGES, true)
                .with(BinlogConnectorConfig.RESOLVE_LIKE_TABLE_SCHEMA, true))
                .with(BinlogConnectorConfig.STORE_ONLY_CAPTURED_DATABASES_DDL, true)
                .with(SchemaHistory.STORE_ONLY_CAPTURED_TABLES_DDL, false)
                .build();

        start(getConnectorClass(), config);
        waitForStreamingRunning(getConnectorName(), DATABASE.getServerName(), getStreamingNamespace());

        String qualifiedRef = "`" + referenceDatabase.getDatabaseName() + "`.`template_table`";
        String alterDbSql = "ALTER DATABASE `" + DATABASE.getDatabaseName() + "` CHARACTER SET utf8mb4";
        try (BinlogTestConnection connection = getTestDatabaseConnection(DATABASE.getDatabaseName())) {
            connection.execute(
                    alterDbSql,
                    "CREATE TABLE `uncaptured_copy` LIKE " + qualifiedRef,
                    "CREATE TABLE `runtime_template` (`id` INT NOT NULL AUTO_INCREMENT PRIMARY KEY, `name` VARCHAR(255) NOT NULL, `status` INT DEFAULT 0)",
                    "CREATE TABLE `shard_005` LIKE `runtime_template`",
                    "INSERT INTO `shard_005` (`name`, `status`) VALUES ('from_runtime_template', 5)",
                    "CREATE TABLE `shard_006` LIKE " + qualifiedRef,
                    "INSERT INTO `shard_006` (`name`, `status`) VALUES ('resolved_with_schema_changes', 6)");
        }

        SourceRecords allRecords = consumeRecordsByTopicUntil(
                (consumed, record) -> DATABASE.topicForTable("shard_006").equals(record.topic()));

        List<SourceRecord> shard005Records = allRecords.recordsForTopic(DATABASE.topicForTable("shard_005"));
        assertThat(shard005Records).isNotNull().hasSize(1);
        assertThat(((Struct) shard005Records.get(0).value()).getStruct("after").getString("name"))
                .isEqualTo("from_runtime_template");

        List<SourceRecord> shard006Records = allRecords.recordsForTopic(DATABASE.topicForTable("shard_006"));
        assertThat(shard006Records).isNotNull().hasSize(1);
        assertThat(((Struct) shard006Records.get(0).value()).getStruct("after").getString("name"))
                .isEqualTo("resolved_with_schema_changes");

        List<String> emittedDdls = allRecords.recordsForTopic(DATABASE.getServerName()).stream()
                .map(record -> ((Struct) record.value()).getString(HistoryRecord.Fields.DDL_STATEMENTS))
                .toList();
        assertThat(emittedDdls).anyMatch(ddl -> ddl != null && ddl.contains("ALTER DATABASE"));
        assertThat(emittedDdls).anyMatch(ddl -> ddl != null && ddl.contains("CREATE TABLE `shard_006`") && !ddl.contains("LIKE"));

        String schemaHistoryContent = java.nio.file.Files.readString(SCHEMA_HISTORY_PATH);
        assertThat(schemaHistoryContent).contains("ALTER DATABASE");
        assertThat(schemaHistoryContent).contains("CREATE TABLE `shard_006`");

        stopConnector();
    }
}
