/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.binlog;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.file.Path;
import java.sql.Types;
import java.time.Instant;
import java.util.BitSet;
import java.util.List;
import java.util.Set;

import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.github.shyiko.mysql.binlog.event.TableMapEventData;
import com.github.shyiko.mysql.binlog.event.TableMapEventMetadata;

import io.debezium.DebeziumException;
import io.debezium.config.Configuration;
import io.debezium.connector.binlog.jdbc.BinlogSystemVariables;
import io.debezium.connector.binlog.jdbc.LowerCaseTableNames;
import io.debezium.connector.binlog.util.TestHelper;
import io.debezium.connector.binlog.util.UniqueDatabase;
import io.debezium.data.EnumeratedValues;
import io.debezium.doc.FixFor;
import io.debezium.pipeline.spi.OffsetContext;
import io.debezium.pipeline.spi.Offsets;
import io.debezium.relational.Column;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import io.debezium.relational.TableSchema;
import io.debezium.relational.history.SchemaHistory;
import io.debezium.relational.history.TableChanges;
import io.debezium.schema.SchemaChangeEvent;
import io.debezium.schema.SchemaNameAdjuster;
import io.debezium.text.ParsingException;
import io.debezium.util.IoUtil;
import io.debezium.util.Testing;

/**
 * @author Randall Hauch
 */
public abstract class BinlogDatabaseSchemaTest<C extends BinlogConnectorConfig, S extends BinlogDatabaseSchema<P, O, ?, ?>, P extends BinlogPartition, O extends BinlogOffsetContext<?>> {

    private static final Path TEST_FILE_PATH = Testing.Files.createTestingPath("dbHistory.log");
    private final UniqueDatabase DATABASE = TestHelper.getUniqueDatabase("testServer", "connector_test", null, null)
            .withDbHistoryPath(TEST_FILE_PATH);

    private static final String SERVER_NAME = "testServer";
    private static final TableId METADATA_KEY_TABLE_ID = new TableId("connector_test", null, "metadataKeys");
    private final String ddlStatements;

    protected S schema;
    protected C connectorConfig;

    protected BinlogDatabaseSchemaTest(String ddlStatements) {
        this.ddlStatements = ddlStatements;
    }

    @BeforeEach
    void beforeEach() {
        Testing.Files.delete(TEST_FILE_PATH);
    }

    protected abstract C getConnectorConfig(Configuration config);

    protected abstract S getSchema(Configuration config, LowerCaseTableNames lowerCaseTableNames);

    protected S getSchema(Configuration config) {
        return getSchema(config, LowerCaseTableNames.CASE_SENSITIVE);
    }

    @Test
    void shouldRejectMissingBinlogMetadataKey() {
        schema = getSchema(metadataKeyConfig().build());
        assertThatThrownBy(() -> schema.validateBinlogMetadataKey(metadataKeyTable()))
                .isInstanceOf(DebeziumException.class)
                .hasMessageContaining(METADATA_KEY_TABLE_ID.toString())
                .hasMessageContaining("message.key.columns");
    }

    @Test
    void shouldRejectNullableUniqueBinlogMetadataKey() {
        schema = getSchema(metadataKeyConfig().build());
        final Table table = metadataKeyTable().edit().setPrimaryKeyNames("candidate").create();
        assertThatThrownBy(() -> schema.validateBinlogMetadataKey(table))
                .isInstanceOf(DebeziumException.class)
                .hasMessageContaining("Nullable unique indexes");
    }

    @Test
    void shouldRejectUnmatchedBinlogMetadataKeyConfiguration() {
        schema = getSchema(metadataKeyConfig()
                .with(BinlogConnectorConfig.MSG_KEY_COLUMNS, "other.table:id;connector_test.metadataKeys:missing")
                .build());
        final Table table = metadataKeyTable().edit().setPrimaryKeyNames("candidate").create();
        assertThatThrownBy(() -> schema.validateBinlogMetadataKey(table))
                .isInstanceOf(DebeziumException.class);
    }

    @Test
    void shouldAllowExplicitBinlogMetadataKey() {
        schema = getSchema(metadataKeyConfig()
                .with(BinlogConnectorConfig.MSG_KEY_COLUMNS, "connector_test.metadataKeys:candidate")
                .build());
        assertThatCode(() -> schema.validateBinlogMetadataKey(metadataKeyTable())).doesNotThrowAnyException();
    }

    @Test
    void shouldAllowNonNullableBinlogMetadataKey() {
        schema = getSchema(metadataKeyConfig().build());
        final Table table = metadataKeyTable().edit().setPrimaryKeyNames("id").create();
        assertThatCode(() -> schema.validateBinlogMetadataKey(table)).doesNotThrowAnyException();
    }

    @Test
    void shouldAllowMissingKeyWhenBinlogMetadataModeIsDisabled() {
        schema = getSchema(metadataKeyConfig().with(BinlogConnectorConfig.BINLOG_METADATA_BASED_SCHEMA, false).build());
        assertThatCode(() -> schema.validateBinlogMetadataKey(metadataKeyTable())).doesNotThrowAnyException();
    }

    @Test
    void shouldIgnoreFilteredTablesInBinlogMetadataKeyValidation() {
        schema = getSchema(metadataKeyConfig().build());
        final Table table = metadataKeyTable().edit().tableId(new TableId("connector_test", null, "excluded")).create();
        assertThatCode(() -> schema.validateBinlogMetadataKey(table)).doesNotThrowAnyException();
        final TableMapEventData metadata = metadataKeyTableMap();
        metadata.setTable("excluded");
        metadata.getEventMetadata().setSimplePrimaryKeys(List.of());
        assertThat(schema.registerTableFromBinlogMetadata(metadata)).isFalse();
    }

    @Test
    void shouldRejectBinlogMetadataKeyAfterPrimaryKeyDropped() {
        schema = getSchema(metadataKeyConfig().build());
        final TableMapEventData metadata = metadataKeyTableMap();
        assertThat(schema.registerTableFromBinlogMetadata(metadata)).isTrue();
        metadata.getEventMetadata().setSimplePrimaryKeys(List.of());
        assertThatThrownBy(() -> schema.registerTableFromBinlogMetadata(metadata))
                .isInstanceOf(DebeziumException.class);
    }

    @Test
    void shouldRejectInconsistentBinlogMetadataKey() {
        schema = getSchema(metadataKeyConfig().build());
        schema.refresh(metadataKeyTable().edit().setPrimaryKeyNames("candidate").create());
        assertThatThrownBy(() -> schema.registerTableFromBinlogMetadata(metadataKeyTableMap()))
                .isInstanceOf(DebeziumException.class)
                .hasMessageContaining("differ from the snapshot or DDL key columns");
    }

    @Test
    void shouldPreserveExplicitBinlogMetadataKeyAcrossRebuild() {
        schema = getSchema(metadataKeyConfig()
                .with(BinlogConnectorConfig.MSG_KEY_COLUMNS, "connector_test.metadataKeys:candidate")
                .build());
        schema.refresh(metadataKeyTable().edit().setPrimaryKeyNames("candidate").create());
        assertThat(schema.registerTableFromBinlogMetadata(metadataKeyTableMap())).isTrue();
        assertThat(schema.schemaFor(METADATA_KEY_TABLE_ID).keySchema().fields())
                .extracting(Field::name).containsExactly("candidate");
    }

    @Test
    @FixFor("debezium/dbz#125")
    void shouldPreserveDeclaredTableIdWhenRebuildingFromLowercaseBinlogMetadata() {
        schema = getSchema(metadataKeyConfig().build(), LowerCaseTableNames.CASE_INSENSITIVE);
        schema.refresh(metadataKeyTable().edit().setPrimaryKeyNames("id").create());
        final var metadata = metadataKeyTableMap();
        final var binlogId = METADATA_KEY_TABLE_ID.toLowercase();
        metadata.setTable(binlogId.table());

        assertThat(schema.registerTableFromBinlogMetadata(metadata)).isTrue();
        assertTableId(binlogId, METADATA_KEY_TABLE_ID);
        assertThat(schema.assignTableNumber(42, binlogId)).isTrue();
        assertThat(schema.getTableId(42)).isEqualTo(METADATA_KEY_TABLE_ID);
    }

    @Test
    @FixFor("debezium/dbz#125")
    void shouldUseServerNameForUnknownTableInBinlogMetadata() {
        schema = getSchema(metadataKeyConfig().build(), LowerCaseTableNames.STORED_IN_LOWERCASE);
        assertThat(schema.registerTableFromBinlogMetadata(metadataKeyTableMap())).isTrue();
        assertTableId(METADATA_KEY_TABLE_ID, METADATA_KEY_TABLE_ID.toLowercase());
    }

    @Test
    @FixFor("debezium/dbz#125")
    void shouldInvalidateLowercaseBinlogMetadataAfterMixedCaseDdl() {
        final var config = metadataKeyConfig().build();
        schema = getSchema(config, LowerCaseTableNames.CASE_INSENSITIVE);
        schema.initializeStorage();
        schema.refresh(metadataKeyTable().edit().setPrimaryKeyNames("id").create());
        final var metadata = metadataKeyTableMap();
        metadata.setTable(METADATA_KEY_TABLE_ID.toLowercase().table());
        assertThat(schema.registerTableFromBinlogMetadata(metadata)).isTrue();

        final var partition = initializePartition(connectorConfig, config);
        final var offset = initializeOffset(connectorConfig);
        offset.setBinlogStartPoint("binlog.001", 400);
        schema.parseStreamingDdl(partition, "ALTER TABLE metadataKeys ADD COLUMN extra INT", METADATA_KEY_TABLE_ID.catalog(), offset, Instant.now())
                .forEach(schema::applySchemaChange);
        assertThat(schema.tableFor(METADATA_KEY_TABLE_ID).columnWithName("extra")).isNotNull();

        assertThat(schema.registerTableFromBinlogMetadata(metadata)).isTrue();
        assertThat(schema.tableFor(METADATA_KEY_TABLE_ID).columnWithName("extra")).isNull();
    }

    @Test
    void shouldPreserveDecodedEnumAndSetMetadataValues() {
        schema = getSchema(metadataKeyConfig().build());
        final String[] options = { "plain", "a''b", "'quoted'", "\"quoted\"", "a\\'b", "a\\nb", "`quoted`", "" };
        final TableMapEventData metadata = metadataKeyTableMap();
        metadata.getEventMetadata().setColumnNames(List.of("id", "e", "s"));
        metadata.getEventMetadata().setEnumStrValues(List.<String[]> of(options));
        metadata.getEventMetadata().setSetStrValues(List.<String[]> of(options));
        metadata.setColumnTypes(new byte[]{ 3, (byte) 247, (byte) 248 });
        metadata.setColumnMetadata(new int[]{ 0, 1, 1 });
        metadata.setColumnNullability(new BitSet());
        assertThat(schema.registerTableFromBinlogMetadata(metadata)).isTrue();

        final var tableSchema = schema.schemaFor(METADATA_KEY_TABLE_ID);
        for (int i = 0; i < options.length; i++) {
            final var value = tableSchema.valueFromColumnData(new Object[]{ i, i + 1, 1L << i });
            for (final var column : List.of("e", "s")) {
                assertThat(value.getString(column)).as("Decoded %s option %s", column, i).isEqualTo(options[i]);
                assertThat(value.schema().field(column).schema().parameters().get("allowed"))
                        .isEqualTo(EnumeratedValues.toCommaSeparatedString(List.of(options)));
            }
        }
    }

    private Configuration.Builder metadataKeyConfig() {
        return DATABASE.defaultConfig()
                .with(BinlogConnectorConfig.BINLOG_METADATA_BASED_SCHEMA, true)
                .with(BinlogConnectorConfig.TABLE_INCLUDE_LIST, "connector_test.metadataKeys");
    }

    private Table metadataKeyTable() {
        return Table.editor().tableId(METADATA_KEY_TABLE_ID)
                .addColumn(Column.editor().name("id").position(1).type("INT").jdbcType(Types.INTEGER).optional(false).create())
                .addColumn(Column.editor().name("candidate").position(2).type("INT").jdbcType(Types.INTEGER).optional(true).create())
                .create();
    }

    private TableMapEventData metadataKeyTableMap() {
        final TableMapEventMetadata metadata = new TableMapEventMetadata();
        metadata.setColumnNames(List.of("id", "candidate"));
        metadata.setSimplePrimaryKeys(List.of(0));
        final TableMapEventData data = new TableMapEventData();
        data.setDatabase(METADATA_KEY_TABLE_ID.catalog());
        data.setTable(METADATA_KEY_TABLE_ID.table());
        data.setColumnTypes(new byte[]{ 3, 3 });
        data.setColumnMetadata(new int[]{ 0, 0 });
        final BitSet nullability = new BitSet();
        nullability.set(1);
        data.setColumnNullability(nullability);
        data.setEventMetadata(metadata);
        return data;
    }

    @AfterEach
    void afterEach() {
        if (schema != null) {
            try {
                schema.close();
            }
            finally {
                schema = null;
            }
        }
    }

    @Test
    void shouldApplyDdlStatementsAndRecover() throws InterruptedException {
        // Testing.Print.enable();
        final Configuration config = DATABASE.defaultConfig().build();
        schema = getSchema(config);
        schema.initializeStorage();
        final P partition = initializePartition(connectorConfig, config);
        final O offset = initializeOffset(connectorConfig);

        // Set up the server ...
        offset.setBinlogStartPoint("binlog.001", 400);
        schema.parseStreamingDdl(partition, "SET " + BinlogSystemVariables.CHARSET_NAME_SERVER + "=utf8mb4", null,
                offset, Instant.now()).forEach(x -> schema.applySchemaChange(x));
        schema.parseStreamingDdl(partition, ddlStatements, "db1",
                offset, Instant.now()).forEach(x -> schema.applySchemaChange(x));
        schema.close();

        // Check that we have tables ...
        assertTableIncluded("connector_test.products");
        assertTableIncluded("connector_test.products_on_hand");
        assertTableIncluded("connector_test.customers");
        assertTableIncluded("connector_test.orders");
        assertHistoryRecorded(config, partition, offset);
    }

    @Test
    void shouldIgnoreUnparseableDdlAndRecover() throws InterruptedException {
        // Testing.Print.enable();
        final Configuration config = DATABASE.defaultConfig()
                .with(SchemaHistory.SKIP_UNPARSEABLE_DDL_STATEMENTS, true)
                .build();
        schema = getSchema(config);
        schema.initializeStorage();

        final P partition = initializePartition(connectorConfig, config);
        final O offset = initializeOffset(connectorConfig);

        // Set up the server ...
        offset.setBinlogStartPoint("binlog.001", 400);
        schema.parseStreamingDdl(partition, "SET " + BinlogSystemVariables.CHARSET_NAME_SERVER + "=utf8mb4", null,
                offset, Instant.now()).forEach(x -> schema.applySchemaChange(x));
        schema.parseStreamingDdl(partition, "xxxCREATE TABLE mytable\n" + ddlStatements, "db1",
                offset, Instant.now()).forEach(x -> schema.applySchemaChange(x));
        schema.parseStreamingDdl(partition, ddlStatements, "db1",
                offset, Instant.now()).forEach(x -> schema.applySchemaChange(x));
        schema.close();

        // Check that we have tables ...
        assertTableIncluded("connector_test.products");
        assertTableIncluded("connector_test.products_on_hand");
        assertTableIncluded("connector_test.customers");
        assertTableIncluded("connector_test.orders");
        assertHistoryRecorded(config, partition, offset);
    }

    @Test
    public void shouldFailOnUnparseableDdl() throws InterruptedException {
        assertThrows(ParsingException.class, () -> {
            // Testing.Print.enable();
            final Configuration config = DATABASE.defaultConfig()
                    .build();
            schema = getSchema(config);
            schema.initializeStorage();
            final P partition = initializePartition(connectorConfig, config);
            final O offset = initializeOffset(connectorConfig);

            // Set up the server ...
            offset.setBinlogStartPoint("binlog.001", 400);
            schema.parseStreamingDdl(partition, "SET " + BinlogSystemVariables.CHARSET_NAME_SERVER + "=utf8mb4", null,
                    offset, Instant.now()).forEach(x -> schema.applySchemaChange(x));
            schema.parseStreamingDdl(partition, "xxxCREATE TABLE mytable\n" + ddlStatements, "db1",
                    offset, Instant.now()).forEach(x -> schema.applySchemaChange(x));
        });
    }

    @Test
    void shouldLoadSystemAndNonSystemTablesAndConsumeOnlyFilteredDatabases() throws InterruptedException {
        // Testing.Print.enable();
        final Configuration config = DATABASE.defaultConfigWithoutDatabaseFilter()
                .with(SchemaHistory.SKIP_UNPARSEABLE_DDL_STATEMENTS, true)
                .build();
        schema = getSchema(config);
        schema.initializeStorage();
        final P partition = initializePartition(connectorConfig, config);
        final O offset = initializeOffset(connectorConfig);

        // Set up the server ...
        offset.setBinlogStartPoint("binlog.001", 400);
        schema.parseStreamingDdl(partition, "SET " + BinlogSystemVariables.CHARSET_NAME_SERVER + "=utf8mb4", null,
                offset, Instant.now()).forEach(x -> schema.applySchemaChange(x));
        schema.parseStreamingDdl(partition, IoUtil.readClassPathResource("ddl/mysql-test-init-5.7.ddl"), "mysql",
                offset, Instant.now()).forEach(x -> schema.applySchemaChange(x));

        offset.setBinlogStartPoint("binlog.001", 1000);
        schema.parseStreamingDdl(partition, ddlStatements, "db1",
                offset, Instant.now()).forEach(x -> schema.applySchemaChange(x));
        schema.close();

        // Check that we have tables ...
        assertTableIncluded("connector_test.products");
        assertTableIncluded("connector_test.products_on_hand");
        assertTableIncluded("connector_test.customers");
        assertTableIncluded("connector_test.orders");
        assertTableExcluded("mysql.columns_priv");
        assertNoTablesExistForDatabase("mysql");
        assertHistoryRecorded(config, partition, offset);
    }

    @Test
    public void shouldLoadSystemAndNonSystemTablesAndConsumeAllDatabases() throws InterruptedException {
        // Testing.Print.enable();
        final Configuration config = DATABASE.defaultConfigWithoutDatabaseFilter()
                .with(SchemaHistory.SKIP_UNPARSEABLE_DDL_STATEMENTS, true)
                .with(BinlogConnectorConfig.TABLE_IGNORE_BUILTIN, false)
                .build();
        schema = getSchema(config);
        schema.initializeStorage();
        final P partition = initializePartition(connectorConfig, config);
        final O offset = initializeOffset(connectorConfig);

        // Set up the server ...
        offset.setBinlogStartPoint("binlog.001", 400);
        schema.parseStreamingDdl(partition, "SET " + BinlogSystemVariables.CHARSET_NAME_SERVER + "=utf8mb4", null,
                offset, Instant.now()).forEach(x -> schema.applySchemaChange(x));
        schema.parseStreamingDdl(partition, IoUtil.readClassPathResource("ddl/mysql-test-init-5.7.ddl"), "mysql",
                offset, Instant.now()).forEach(x -> schema.applySchemaChange(x));

        offset.setBinlogStartPoint("binlog.001", 1000);
        schema.parseStreamingDdl(partition, ddlStatements, "db1",
                offset, Instant.now()).forEach(x -> schema.applySchemaChange(x));
        schema.close();

        // Check that we have tables ...
        assertTableIncluded("connector_test.products");
        assertTableIncluded("connector_test.products_on_hand");
        assertTableIncluded("connector_test.customers");
        assertTableIncluded("connector_test.orders");
        assertTableIncluded("mysql.columns_priv");
        assertTablesExistForDatabase("mysql");
        assertHistoryRecorded(config, partition, offset);
    }

    @Test
    void shouldAllowDecimalPrecision() throws InterruptedException {
        // Testing.Print.enable();
        final Configuration config = DATABASE.defaultConfig()
                .with(SchemaHistory.SKIP_UNPARSEABLE_DDL_STATEMENTS, false)
                .build();
        schema = getSchema(config);
        schema.initializeStorage();
        final P partition = initializePartition(connectorConfig, config);
        final O offset = initializeOffset(connectorConfig);

        // Set up the server ...
        offset.setBinlogStartPoint("binlog.001", 400);
        schema.parseStreamingDdl(partition, IoUtil.readClassPathResource("ddl/mysql-decimal-issue.ddl"), "db1",
                offset, Instant.now()).forEach(x -> schema.applySchemaChange(x));
        schema.close();

        assertTableIncluded("connector_test.business_order");
        assertTableIncluded("connector_test.business_order_detail");
        assertHistoryRecorded(config, partition, offset);
    }

    @Test
    @FixFor("DBZ-3622")
    public void shouldStoreNonCapturedDatabase() throws InterruptedException {
        // Testing.Print.enable();
        final Configuration config = DATABASE.defaultConfig()
                .with(SchemaHistory.SKIP_UNPARSEABLE_DDL_STATEMENTS, false)
                .with(BinlogConnectorConfig.DATABASE_INCLUDE_LIST, "captured")
                .build();
        schema = getSchema(config);
        schema.initializeStorage();
        final P partition = initializePartition(connectorConfig, config);
        final O offset = initializeOffset(connectorConfig);

        // Set up the server ...
        offset.setBinlogStartPoint("binlog.001", 400);
        schema.parseStreamingDdl(partition, IoUtil.readClassPathResource("ddl/mysql-schema-captured.ddl"), "db1",
                offset, Instant.now()).forEach(x -> schema.applySchemaChange(x));
        schema.close();

        assertTableIncluded("captured.ct");
        assertTableIncluded("captured.nct");
        assertTableExcluded("non_captured.nct");

        final Configuration configFull = DATABASE.defaultConfigWithoutDatabaseFilter().build();
        schema = getSchema(configFull);
        schema.recover(Offsets.of(partition, offset));

        assertTableIncluded("captured.ct");
        assertTableIncluded("captured.nct");
        assertTableIncluded("non_captured.nct");
    }

    @Test
    @FixFor("DBZ-3622")
    public void shouldNotStoreNonCapturedDatabase() throws InterruptedException {
        // Testing.Print.enable();
        final Configuration config = DATABASE.defaultConfig()
                .with(SchemaHistory.SKIP_UNPARSEABLE_DDL_STATEMENTS, false)
                .with(BinlogConnectorConfig.DATABASE_INCLUDE_LIST, "captured")
                .with(SchemaHistory.STORE_ONLY_CAPTURED_TABLES_DDL, true)
                .build();
        schema = getSchema(config);
        schema.initializeStorage();
        final P partition = initializePartition(connectorConfig, config);
        final O offset = initializeOffset(connectorConfig);

        // Set up the server ...
        offset.setBinlogStartPoint("binlog.001", 400);
        schema.parseStreamingDdl(partition, IoUtil.readClassPathResource("ddl/mysql-schema-captured.ddl"), "db1",
                offset, Instant.now()).forEach(x -> schema.applySchemaChange(x));
        schema.close();

        assertTableIncluded("captured.ct");
        assertTableIncluded("captured.nct");
        assertTableExcluded("non_captured.nct");

        final Configuration configFull = DATABASE.defaultConfigWithoutDatabaseFilter().build();
        schema = getSchema(configFull);
        schema.recover(Offsets.of(partition, offset));

        assertTableIncluded("captured.ct");
        assertTableIncluded("captured.nct");
        assertTableExcluded("non_captured.nct");
    }

    @Test
    @FixFor("DBZ-3622")
    public void shouldStoreNonCapturedTable() throws InterruptedException {
        // Testing.Print.enable();
        final Configuration config = DATABASE.defaultConfigWithoutDatabaseFilter()
                .with(SchemaHistory.SKIP_UNPARSEABLE_DDL_STATEMENTS, false)
                .with(BinlogConnectorConfig.TABLE_INCLUDE_LIST, "captured.ct")
                .build();
        schema = getSchema(config);
        schema.initializeStorage();
        final P partition = initializePartition(connectorConfig, config);
        final O offset = initializeOffset(connectorConfig);

        // Set up the server ...
        offset.setBinlogStartPoint("binlog.001", 400);
        schema.parseStreamingDdl(partition, IoUtil.readClassPathResource("ddl/mysql-schema-captured.ddl"), "db1",
                offset, Instant.now()).forEach(x -> schema.applySchemaChange(x));
        schema.close();

        assertTableIncluded("captured.ct");
        assertTableExcluded("captured.nct");
        assertTableExcluded("non_captured.nct");

        final Configuration configFull = DATABASE.defaultConfigWithoutDatabaseFilter().build();
        schema = getSchema(configFull);
        schema.recover(Offsets.of(partition, offset));

        assertTableIncluded("captured.ct");
        assertTableIncluded("captured.nct");
        assertTableIncluded("non_captured.nct");
    }

    @Test
    @FixFor("DBZ-3622")
    public void shouldNotStoreNonCapturedTable() throws InterruptedException {
        // Testing.Print.enable();
        final Configuration config = DATABASE.defaultConfigWithoutDatabaseFilter()
                .with(SchemaHistory.SKIP_UNPARSEABLE_DDL_STATEMENTS, false)
                .with(SchemaHistory.STORE_ONLY_CAPTURED_TABLES_DDL, true)
                .with(BinlogConnectorConfig.TABLE_INCLUDE_LIST, "captured.ct")
                .build();
        schema = getSchema(config);
        schema.initializeStorage();
        final P partition = initializePartition(connectorConfig, config);
        final O offset = initializeOffset(connectorConfig);

        // Set up the server ...
        offset.setBinlogStartPoint("binlog.001", 400);
        schema.parseStreamingDdl(partition, IoUtil.readClassPathResource("ddl/mysql-schema-captured.ddl"), "db1",
                offset, Instant.now()).forEach(x -> schema.applySchemaChange(x));
        schema.close();

        assertTableIncluded("captured.ct");
        assertTableExcluded("captured.nct");
        assertTableExcluded("non_captured.nct");

        final Configuration configFull = DATABASE.defaultConfigWithoutDatabaseFilter().build();
        schema = getSchema(configFull);
        schema.recover(Offsets.of(partition, offset));

        assertTableIncluded("captured.ct");
        assertTableExcluded("captured.nct");
        assertTableExcluded("non_captured.nct");
    }

    @Test
    void addCommentToSchemaTest() {
        final Configuration config = DATABASE.defaultConfig()
                .with(SchemaHistory.SKIP_UNPARSEABLE_DDL_STATEMENTS, false)
                .with(BinlogConnectorConfig.DATABASE_INCLUDE_LIST, "captured")
                .with(SchemaHistory.STORE_ONLY_CAPTURED_TABLES_DDL, true)
                .with(BinlogConnectorConfig.INCLUDE_SCHEMA_COMMENTS, true)
                .build();
        schema = getSchema(config);
        schema.initializeStorage();
        final P partition = initializePartition(connectorConfig, config);
        final O offset = initializeOffset(connectorConfig);

        // Set up the server ...
        offset.setBinlogStartPoint("binlog.001", 400);
        schema.parseStreamingDdl(partition, IoUtil.readClassPathResource("ddl/mysql-schema-captured.ddl"), "db1",
                offset, Instant.now()).forEach(x -> schema.applySchemaChange(x));
        schema.close();

        assertTableSchemaComments("captured.ct", "id", null);
        assertTableSchemaComments("captured.ct", "code", "order code");
    }

    @Test
    @FixFor("DBZ-6945")
    public void shouldProduceCorrectTableChangesForDropStatement() {
        // Testing.Print.enable();
        final Configuration config = DATABASE.defaultConfig().build();
        schema = getSchema(config);
        schema.initializeStorage();
        final P partition = initializePartition(connectorConfig, config);
        final O offset = initializeOffset(connectorConfig);

        // Set up the server ...
        offset.setBinlogStartPoint("binlog.001", 400);
        List<SchemaChangeEvent> schemaChangeEvents = schema.parseStreamingDdl(partition, "DROP TABLE IF EXISTS connector_test.products", "db1",
                offset, Instant.now());

        schema.close();

        assertThat(schemaChangeEvents.size()).isEqualTo(1);
        TableChanges.TableChange tableChange = schemaChangeEvents.get(0).getTableChanges().iterator().next();
        assertThat(tableChange.getTable()).isEqualTo(null);
        assertThat(tableChange.getType()).isEqualTo(TableChanges.TableChangeType.DROP);
        assertThat(tableChange.getId()).isEqualTo(TableId.parse("connector_test.products"));

    }

    @Test
    @FixFor("debezium/dbz#2973")
    public void shouldClearIncludedMappingWhenTableNumberReassignedToExcludedTable() {
        final TableId customers = TableId.parse("connector_test.customers");
        final TableId productsOnHand = TableId.parse("connector_test.products_on_hand");
        setupCustomerIncludedSchema();

        assertThat(schema.assignTableNumber(42, customers)).isTrue();
        assertThat(schema.getTableId(42)).isEqualTo(customers);

        assertThat(schema.assignTableNumber(42, productsOnHand)).isFalse();
        assertThat(schema.getTableId(42)).isNull();
        assertThat(schema.getExcludeTableId(42)).isEqualTo(productsOnHand);
    }

    @Test
    @FixFor("debezium/dbz#2973")
    public void shouldClearExcludedMappingWhenTableNumberReassignedToIncludedTable() {
        final TableId customers = TableId.parse("connector_test.customers");
        final TableId productsOnHand = TableId.parse("connector_test.products_on_hand");
        setupCustomerIncludedSchema();

        assertThat(schema.assignTableNumber(42, productsOnHand)).isFalse();
        assertThat(schema.getExcludeTableId(42)).isEqualTo(productsOnHand);

        assertThat(schema.assignTableNumber(42, customers)).isTrue();
        assertThat(schema.getExcludeTableId(42)).isNull();
        assertThat(schema.getTableId(42)).isEqualTo(customers);
    }

    @Test
    @FixFor("debezium/dbz#2973")
    public void shouldRestoreIncludedMappingWhenTableNumberReassignedBackFromExcluded() {
        final TableId customers = TableId.parse("connector_test.customers");
        final TableId productsOnHand = TableId.parse("connector_test.products_on_hand");
        setupCustomerIncludedSchema();

        schema.assignTableNumber(42, customers);
        schema.assignTableNumber(42, productsOnHand);
        schema.assignTableNumber(42, customers);

        assertThat(schema.getTableId(42)).isEqualTo(customers);
        assertThat(schema.getExcludeTableId(42)).isNull();
    }

    @Test
    @FixFor("debezium/dbz#2973")
    public void shouldAssignTableNumberWithoutPriorMapping() {
        final TableId customers = TableId.parse("connector_test.customers");
        final TableId productsOnHand = TableId.parse("connector_test.products_on_hand");
        setupCustomerIncludedSchema();

        assertThat(schema.assignTableNumber(7, customers)).isTrue();
        assertThat(schema.getTableId(7)).isEqualTo(customers);
        assertThat(schema.getExcludeTableId(7)).isNull();

        assertThat(schema.assignTableNumber(8, productsOnHand)).isFalse();
        assertThat(schema.getExcludeTableId(8)).isEqualTo(productsOnHand);
        assertThat(schema.getTableId(8)).isNull();
    }

    @Test
    @FixFor("debezium/dbz#2973")
    public void shouldReassignTableNumberBetweenEqualWidthIncludedTables() {
        final TableId customers = TableId.parse("connector_test.customers");
        final TableId products = TableId.parse("connector_test.products");
        setupCustomerAndProductsIncludedSchema();

        assertThat(schema.assignTableNumber(42, customers)).isTrue();
        assertThat(schema.getTableId(42)).isEqualTo(customers);

        assertThat(schema.assignTableNumber(42, products)).isTrue();
        assertThat(schema.getTableId(42)).isEqualTo(products);
    }

    @Test
    @FixFor("debezium/dbz#2973")
    public void shouldClearIncludedMappingWhenTableNumberReusedAcrossDatabases() {
        final TableId customers = TableId.parse("connector_test.customers");
        final TableId otherDatabaseTable = TableId.parse("other_db.customers");
        setupCustomerIncludedSchema();

        assertThat(schema.assignTableNumber(42, customers)).isTrue();
        assertThat(schema.getTableId(42)).isEqualTo(customers);

        assertThat(schema.assignTableNumber(42, otherDatabaseTable)).isFalse();
        assertThat(schema.getTableId(42)).isNull();
        assertThat(schema.getExcludeTableId(42)).isEqualTo(otherDatabaseTable);
    }

    private void setupCustomerIncludedSchema() {
        final Configuration config = DATABASE.defaultConfig()
                .with(BinlogConnectorConfig.TABLE_INCLUDE_LIST, "connector_test.customers")
                .build();
        schema = getSchema(config);
        schema.initializeStorage();
        final P partition = initializePartition(connectorConfig, config);
        final O offset = initializeOffset(connectorConfig);
        offset.setBinlogStartPoint("binlog.001", 400);
        schema.parseStreamingDdl(partition, ddlStatements, "db1", offset, Instant.now())
                .forEach(x -> schema.applySchemaChange(x));

        assertTableIncluded("connector_test.customers");
        assertTableExcluded("connector_test.products_on_hand");
    }

    private void setupCustomerAndProductsIncludedSchema() {
        final Configuration config = DATABASE.defaultConfig()
                .with(BinlogConnectorConfig.TABLE_INCLUDE_LIST, "connector_test.customers,connector_test.products")
                .build();
        schema = getSchema(config);
        schema.initializeStorage();
        final P partition = initializePartition(connectorConfig, config);
        final O offset = initializeOffset(connectorConfig);
        offset.setBinlogStartPoint("binlog.001", 400);
        schema.parseStreamingDdl(partition, ddlStatements, "db1", offset, Instant.now())
                .forEach(x -> schema.applySchemaChange(x));

        assertTableIncluded("connector_test.customers");
        assertTableIncluded("connector_test.products");
    }

    @Test
    @FixFor("debezium/dbz#125")
    public void shouldKeepNamesAsWrittenWithCaseSensitiveTableNames() throws InterruptedException {
        final var partitionAndOffset = applyMixedCaseDdl(LowerCaseTableNames.CASE_SENSITIVE);

        assertThat(schema.tableFor(new TableId("MyDb", null, "Qualified")).id()).isEqualTo(new TableId("MyDb", null, "Qualified"));
        assertThat(schema.tableFor(new TableId("mydb", null, "qualified"))).isNull();
        assertRecoveredTableIds(LowerCaseTableNames.CASE_SENSITIVE, partitionAndOffset, new TableId("MyDb", null, "Qualified"));
    }

    @Test
    @FixFor("debezium/dbz#125")
    public void shouldUseLowercaseNamesWhenTableNamesAreStoredInLowercase() throws InterruptedException {
        final var partitionAndOffset = applyMixedCaseDdl(LowerCaseTableNames.STORED_IN_LOWERCASE);

        assertTableId(new TableId("MYDB", null, "QUALIFIED"), new TableId("mydb", null, "qualified"));
        assertTableId(new TableId("MyDb", null, "Unqualified"), new TableId("mydb", null, "unqualified"));
        assertTableIncluded("mydb.qualified");
        assertThat(schema.assignTableNumber(1, new TableId("mydb", null, "qualified"))).isTrue();
        assertThat(schema.getTableId(1)).isEqualTo(new TableId("mydb", null, "qualified"));
        assertThat(schema.capturedTablesAsStringArray()).contains("mydb.qualified", "mydb.unqualified");
        assertRecoveredTableIds(LowerCaseTableNames.STORED_IN_LOWERCASE, partitionAndOffset,
                new TableId("mydb", null, "qualified"), new TableId("mydb", null, "unqualified"));
    }

    @Test
    @FixFor("debezium/dbz#125")
    public void shouldUseNamesAsCreatedWhenTableNamesAreCaseInsensitive() throws InterruptedException {
        final var partitionAndOffset = applyMixedCaseDdl(LowerCaseTableNames.CASE_INSENSITIVE);

        // TABLE_MAP events use lowercase names, and MySQL records the session database in lowercase
        assertTableId(new TableId("mydb", null, "qualified"), new TableId("MyDb", null, "Qualified"));
        assertTableId(new TableId("mydb", null, "unqualified"), new TableId("MyDb", null, "Unqualified"));
        assertTableIncluded("MyDb.Qualified");
        assertThat(schema.assignTableNumber(1, new TableId("mydb", null, "qualified"))).isTrue();
        assertThat(schema.getTableId(1)).isEqualTo(new TableId("MyDb", null, "Qualified"));
        assertThat(schema.capturedTablesAsStringArray()).contains("MyDb.Qualified", "MyDb.Unqualified");
        assertRecoveredTableIds(LowerCaseTableNames.CASE_INSENSITIVE, partitionAndOffset,
                new TableId("MyDb", null, "Qualified"), new TableId("MyDb", null, "Unqualified"));
    }

    @Test
    @FixFor("debezium/dbz#125")
    void shouldDiscardTablesAndSchemasWhenDroppingMixedCaseDatabase() {
        final var offsets = applyMixedCaseDdl(LowerCaseTableNames.CASE_INSENSITIVE);
        final var partition = offsets.getTheOnlyPartition();
        final var offset = offsets.getTheOnlyOffset();
        final var dropped = new TableId("MyDb", null, "Qualified");
        final var retained = new TableId("OtherDb", null, "Qualified");
        schema.parseStreamingDdl(partition, "CREATE TABLE OtherDb.Qualified (id INT PRIMARY KEY)", null, offset, Instant.now())
                .forEach(schema::applySchemaChange);
        assertTableId(dropped, dropped);
        final var otherSchema = schema.schemaFor(retained);

        schema.parseStreamingDdl(partition, "DROP DATABASE MyDb", null, offset, Instant.now()).forEach(schema::applySchemaChange);

        assertThat(schema.tableFor(dropped)).isNull();
        assertThat(schema.schemaFor(dropped)).isNull();
        assertThat(schema.assignTableNumber(42, dropped.toLowercase())).isFalse();
        assertThat(schema.tableIds()).containsExactly(retained.lookupKey(true));
        assertThat(schema.schemaFor(retained)).isSameAs(otherSchema);
    }

    @Test
    @FixFor("debezium/dbz#125")
    void shouldKeepTheServerNameOfAnEmptyDatabaseAfterRecovery() throws InterruptedException {
        final var config = DATABASE.defaultConfigWithoutDatabaseFilter().build();
        schema = getSchema(config, LowerCaseTableNames.CASE_INSENSITIVE);
        schema.initializeStorage();
        final var partition = initializePartition(connectorConfig, config);
        final var offset = initializeOffset(connectorConfig);
        offset.setBinlogStartPoint("binlog.001", 400);
        schema.parseStreamingDdl(partition, "CREATE DATABASE MyDb", null, offset, Instant.now()).forEach(schema::applySchemaChange);
        schema.close();

        schema = getSchema(config, LowerCaseTableNames.CASE_INSENSITIVE);
        schema.initializeDatabaseNames(() -> List.of("MyDb"));
        schema.recover(Offsets.of(partition, offset));
        schema.parseStreamingDdl(partition, "CREATE TABLE Member (id INT PRIMARY KEY)", "mydb", offset, Instant.now())
                .forEach(schema::applySchemaChange);

        assertTableId(new TableId("mydb", null, "member"), new TableId("MyDb", null, "Member"));
    }

    /**
     * Applies DDL that names a database and tables with mixed case, the way the statements are recorded in the binlog.
     */
    private Offsets<P, O> applyMixedCaseDdl(LowerCaseTableNames lowerCaseTableNames) {
        final Configuration config = DATABASE.defaultConfigWithoutDatabaseFilter().build();
        schema = getSchema(config, lowerCaseTableNames);
        schema.initializeStorage();
        final P partition = initializePartition(connectorConfig, config);
        final O offset = initializeOffset(connectorConfig);
        offset.setBinlogStartPoint("binlog.001", 400);

        final String sessionDatabase = lowerCaseTableNames == LowerCaseTableNames.CASE_SENSITIVE ? "MyDb" : "mydb";
        schema.parseStreamingDdl(partition, "CREATE DATABASE MyDb", null, offset, Instant.now()).forEach(schema::applySchemaChange);
        schema.parseStreamingDdl(partition, "CREATE TABLE MyDb.Qualified (id INT PRIMARY KEY)", null, offset, Instant.now())
                .forEach(schema::applySchemaChange);
        schema.parseStreamingDdl(partition, "CREATE TABLE Unqualified (id INT PRIMARY KEY)", sessionDatabase, offset, Instant.now())
                .forEach(schema::applySchemaChange);
        return Offsets.of(partition, offset);
    }

    private void assertTableId(TableId lookupId, TableId expectedId) {
        final Table table = schema.tableFor(lookupId);
        assertThat(table).isNotNull();
        assertThat(table.id()).isEqualTo(expectedId);
        assertThat(schema.schemaFor(lookupId).id()).isEqualTo(expectedId);
    }

    private void assertRecoveredTableIds(LowerCaseTableNames lowerCaseTableNames, Offsets<P, O> offsets, TableId... expectedIds)
            throws InterruptedException {
        // Close the schema first, so that the recovered schema can register its metrics under the same name
        schema.close();
        try (S recovered = getSchema(DATABASE.defaultConfigWithoutDatabaseFilter().build(), lowerCaseTableNames)) {
            recovered.recover(offsets);
            for (TableId expectedId : expectedIds) {
                final Table table = recovered.tableFor(expectedId);
                assertThat(table).isNotNull();
                assertThat(table.id()).isEqualTo(expectedId);
            }
        }
    }

    protected void assertTableSchemaComments(String tableName, String column, String comments) {
        TableId tableId = TableId.parse(tableName);
        TableSchema tableSchema = schema.schemaFor(tableId);
        Schema valueSchema = tableSchema.valueSchema();
        Field columnField = valueSchema.field(column);
        assertThat(columnField.schema().doc()).isEqualTo(comments);
    }

    protected void assertTableIncluded(String fullyQualifiedTableName) {
        TableId tableId = TableId.parse(fullyQualifiedTableName);
        TableSchema tableSchema = schema.schemaFor(tableId);
        assertThat(tableSchema).isNotNull();
        assertThat(tableSchema.keySchema().name()).isEqualTo(SchemaNameAdjuster.validFullname(SERVER_NAME + "." + fullyQualifiedTableName + ".Key"));
        assertThat(tableSchema.valueSchema().name()).isEqualTo(SchemaNameAdjuster.validFullname(SERVER_NAME + "." + fullyQualifiedTableName + ".Value"));
    }

    protected void assertTableExcluded(String fullyQualifiedTableName) {
        TableId tableId = TableId.parse(fullyQualifiedTableName);
        assertThat(schema.schemaFor(tableId)).isNull();
    }

    protected void assertNoTablesExistForDatabase(String dbName) {
        assertThat(schema.tableIds().stream().filter(id -> id.catalog().equals(dbName)).count()).isEqualTo(0);
    }

    protected void assertTablesExistForDatabase(String dbName) {
        assertThat(schema.tableIds().stream().filter(id -> id.catalog().equals(dbName)).count()).isGreaterThan(0);
    }

    protected void assertHistoryRecorded(Configuration config, P partition, OffsetContext offset) throws InterruptedException {
        try (S duplicate = getSchema(config)) {
            duplicate.recover(Offsets.of(partition, offset));

            // Make sure table is defined in each ...
            assertThat(duplicate.tableIds()).isEqualTo(schema.tableIds());
            for (int i = 0; i != 2; ++i) {
                duplicate.tableIds().forEach(tableId -> {
                    TableSchema dupSchema = duplicate.schemaFor(tableId);
                    TableSchema tableSchema = schema.schemaFor(tableId);
                    assertThat(tableSchema).isEqualTo(dupSchema);
                    Table dupTable = duplicate.tableFor(tableId);
                    Table table = schema.tableFor(tableId);
                    assertThat(table).isEqualTo(dupTable);
                });
                schema.tableIds().forEach(tableId -> {
                    TableSchema dupSchema = duplicate.schemaFor(tableId);
                    TableSchema tableSchema = schema.schemaFor(tableId);
                    assertThat(tableSchema).isEqualTo(dupSchema);
                    Table dupTable = duplicate.tableFor(tableId);
                    Table table = schema.tableFor(tableId);
                    assertThat(table).isEqualTo(dupTable);
                });
                duplicate.refreshSchemas();
            }
        }
    }

    protected void printStatements(String dbName, Set<TableId> tables, String ddlStatements) {
        Testing.print("Running DDL for '" + dbName + "': " + ddlStatements + " changing tables '" + tables + "'");
    }

    protected abstract P initializePartition(C connectorConfig, Configuration taskConfig);

    protected abstract O initializeOffset(C connectorConfig);

}
