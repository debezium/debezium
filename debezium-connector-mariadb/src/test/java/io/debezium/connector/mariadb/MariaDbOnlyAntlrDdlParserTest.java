/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.mariadb;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertFalse;

import java.util.Properties;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.debezium.config.CommonConnectorConfig;
import io.debezium.config.CommonConnectorConfig.EventConvertingFailureHandlingMode;
import io.debezium.connector.binlog.BinlogConnectorConfig;
import io.debezium.connector.mariadb.antlr.MariaDbAntlrDdlParser;
import io.debezium.connector.mariadb.charset.MariaDbCharsetRegistry;
import io.debezium.connector.mariadb.jdbc.MariaDbDefaultValueConverter;
import io.debezium.connector.mariadb.jdbc.MariaDbValueConverters;
import io.debezium.connector.mariadb.util.MariaDbValueConvertersFactory;
import io.debezium.doc.FixFor;
import io.debezium.jdbc.TemporalPrecisionMode;
import io.debezium.relational.Column;
import io.debezium.relational.CustomConverterRegistry;
import io.debezium.relational.RelationalDatabaseConnectorConfig;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import io.debezium.relational.TableSchema;
import io.debezium.relational.TableSchemaBuilder;
import io.debezium.relational.Tables;
import io.debezium.relational.ddl.DdlChanges;
import io.debezium.relational.ddl.SimpleDdlParserListener;
import io.debezium.schema.DefaultTopicNamingStrategy;
import io.debezium.schema.FieldNameSelector;
import io.debezium.schema.SchemaNameAdjuster;

public class MariaDbOnlyAntlrDdlParserTest {

    private MariaDbAntlrDdlParser parser;
    private Tables tables;
    private SimpleDdlParserListener listener;
    private MariaDbValueConverters converters;
    private TableSchemaBuilder tableSchemaBuilder;
    private Properties properties;

    protected MariaDbAntlrDdlParser getParser(SimpleDdlParserListener listener) {
        return new MariaDbAntlrDdlParserTest.MariaDbDdlParserWithSimpleTestListener(listener);
    }

    protected MariaDbAntlrDdlParser getParser(SimpleDdlParserListener listener, boolean includeViews) {
        return new MariaDbAntlrDdlParserTest.MariaDbDdlParserWithSimpleTestListener(listener, includeViews);
    }

    protected MariaDbAntlrDdlParser getParser(SimpleDdlParserListener listener, Tables.TableFilter tableFilter) {
        return new MariaDbAntlrDdlParserTest.MariaDbDdlParserWithSimpleTestListener(listener, tableFilter);
    }

    protected MariaDbAntlrDdlParser getParser(SimpleDdlParserListener listener, boolean includeViews, boolean includeComments) {
        return new MariaDbAntlrDdlParserTest.MariaDbDdlParserWithSimpleTestListener(listener, includeViews, includeComments);
    }

    protected MariaDbValueConverters getValueConverters() {
        return new MariaDbValueConvertersFactory().create(
                RelationalDatabaseConnectorConfig.DecimalHandlingMode.DOUBLE,
                TemporalPrecisionMode.ADAPTIVE_TIME_MICROSECONDS,
                BinlogConnectorConfig.BigIntUnsignedHandlingMode.PRECISE,
                CommonConnectorConfig.BinaryHandlingMode.BYTES,
                EventConvertingFailureHandlingMode.WARN);
    }

    protected MariaDbDefaultValueConverter getDefaultValueConverters(MariaDbValueConverters valueConverters) {
        return new MariaDbDefaultValueConverter(valueConverters);
    }

    public static class MariaDbDdlParserWithSimpleTestListener extends MariaDbAntlrDdlParser {
        public MariaDbDdlParserWithSimpleTestListener(DdlChanges listener) {
            this(listener, false);
        }

        public MariaDbDdlParserWithSimpleTestListener(DdlChanges listener, Tables.TableFilter tableFilter) {
            this(listener, false, false, tableFilter);
        }

        public MariaDbDdlParserWithSimpleTestListener(DdlChanges listener, boolean includeViews) {
            this(listener, includeViews, false, Tables.TableFilter.includeAll());
        }

        public MariaDbDdlParserWithSimpleTestListener(DdlChanges listener, boolean includeViews, boolean includeComments) {
            this(listener, includeViews, includeComments, Tables.TableFilter.includeAll());
        }

        public MariaDbDdlParserWithSimpleTestListener(DdlChanges listener, boolean includeViews, boolean includeComments, Tables.TableFilter tableFilter) {
            super(false, includeViews, includeComments, tableFilter, new MariaDbCharsetRegistry());
            this.ddlChanges = listener;
        }
    }

    @BeforeEach
    public void beforeEach() {
        listener = new SimpleDdlParserListener();
        converters = getValueConverters();
        parser = getParser(listener);
        tables = new Tables();
        tableSchemaBuilder = new TableSchemaBuilder(
                converters,
                getDefaultValueConverters(converters),
                SchemaNameAdjuster.NO_OP, new CustomConverterRegistry(null), SchemaBuilder.struct().build(),
                FieldNameSelector.defaultSelector(SchemaNameAdjuster.NO_OP), false,
                EventConvertingFailureHandlingMode.WARN);
        properties = new Properties();
        properties.put("topic.prefix", "test");
    }

    @Test
    @FixFor("debezium/dbz#373")
    public void shouldKeepCharsetForCollationWithoutCharsetPrefix() {
        // MariaDB collations without a charset prefix select the variant of the current charset
        parser.parse("create database db1 character set utf8mb3;", tables);
        parser.parse("create table db1.a (id int primary key, v varchar(10)) collate uca1400_ai_ci;", tables);
        parser.parse("create table db1.c (id int primary key, v varchar(10)) character set utf8mb4;", tables);
        parser.parse("alter table db1.c collate uca1400_ai_ci;", tables);
        parser.parse("alter table db1.c add column w varchar(10);", tables);
        parser.parse("create table db1.d (id int primary key, v varchar(10)) character set utf8mb4;", tables);
        parser.parse("alter table db1.d collate utf8mb4_uca1400_ai_ci, add column w varchar(10) collate latin1_general_nopad_ci;", tables);

        assertThat(tables.forTable(new TableId("db1", null, "a")).columnWithName("v").charsetName()).isEqualTo("utf8mb3");
        assertThat(tables.forTable(new TableId("db1", null, "c")).columnWithName("w").charsetName()).isEqualTo("utf8mb4");
        assertThat(tables.forTable(new TableId("db1", null, "d")).defaultCharsetName()).isEqualTo("utf8mb4");
        assertThat(tables.forTable(new TableId("db1", null, "d")).columnWithName("w").charsetName()).isEqualTo("latin1");
    }

    @Test
    @FixFor("debezium/dbz#2891")
    public void shouldUseColumnCollationAfterOtherColumnAttributes() {
        parser.parse("create database db1 character set utf8mb4;", tables);
        parser.parse("create table db1.collate_test (id int primary key, " +
                "before_attr varchar(32) collate latin1_bin not null, " +
                "after_attr varchar(32) not null collate latin1_bin, " +
                "without_prefix varchar(32) not null collate uca1400_ai_ci, " +
                "to_modify varchar(32) not null, " +
                "to_change varchar(32) not null) character set utf8mb4;", tables);
        parser.parse("alter table db1.collate_test add column added varchar(32) not null collate latin1_bin;", tables);
        parser.parse("alter table db1.collate_test modify column to_modify varchar(32) not null collate latin1_bin;", tables);
        parser.parse("alter table db1.collate_test change column to_change renamed varchar(32) not null collate latin1_bin;", tables);

        final var table = tables.forTable(new TableId("db1", null, "collate_test"));
        assertThat(table.columnWithName("before_attr").charsetName()).isEqualTo("latin1");
        assertThat(table.columnWithName("after_attr").charsetName()).isEqualTo("latin1");
        assertThat(table.columnWithName("without_prefix").charsetName()).isEqualTo("utf8mb4");
        assertThat(table.columnWithName("added").charsetName()).isEqualTo("latin1");
        assertThat(table.columnWithName("to_modify").charsetName()).isEqualTo("latin1");
        assertThat(table.columnWithName("renamed").charsetName()).isEqualTo("latin1");
        assertThat(table.columnWithName("to_change")).isNull();
    }

    @Test
    @FixFor("debezium/dbz#2764")
    public void shouldPreserveDdlWithNoBackslashEscapes() {
        parser.parse("SET sql_mode = 'NO_BACKSLASH_ESCAPES'", tables);
        final var ddl = "CREATE TABLE `t\\x` (v VARCHAR(64) DEFAULT n'한😀\\', /* \\' */ nullable INT DEFAULT \\N)";
        final var changes = parser.parse(ddl, tables);

        final var table = tables.forTable(new TableId(null, null, "t\\x"));
        assertThat(table.columnWithName("v").defaultValueExpression()).contains("한😀\\");
        assertThat(table.columnWithName("nullable").isOptional()).isTrue();
        assertThat(getColumnSchema(table, "nullable").defaultValue()).isNull();
        assertThat(changes.isEmpty()).isFalse();
        changes.getEventsByDatabase((database, events) -> assertThat(events)
                .extracting(event -> event.statement()).containsExactly(ddl));
    }

    @Test
    @FixFor("debezium/dbz#2842")
    void shouldParseAlterDatabaseWithDefaultCharsetWithoutDatabaseName() {
        parser.parse("CREATE DATABASE db1 CHARACTER SET latin1;", tables);
        parser.parse("USE db1;", tables);

        parser.parse("ALTER DATABASE DEFAULT CHARACTER SET utf8mb4;", tables);
        parser.parse("USE db1;", tables);
        assertThat(parser.systemVariables().getVariable("character_set_database")).isEqualToIgnoringCase("utf8mb4");

        parser.parse("ALTER SCHEMA DEFAULT CHARSET latin2 DEFAULT COLLATE latin2_general_ci;", tables);
        parser.parse("USE db1;", tables);
        assertThat(parser.systemVariables().getVariable("character_set_database")).isEqualToIgnoringCase("latin2");
    }

    @Test
    @FixFor("debezium/dbz#2842")
    void shouldParseAlterDatabaseWithDefaultCharsetAndDatabaseName() {
        parser.parse("CREATE DATABASE db1 CHARACTER SET latin1;", tables);
        parser.parse("CREATE DATABASE db2 CHARACTER SET latin1;", tables);
        parser.parse("USE db1;", tables);

        parser.parse("ALTER DATABASE db2 DEFAULT CHARSET latin2;", tables);
        parser.parse("USE db1;", tables);
        assertThat(parser.systemVariables().getVariable("character_set_database")).isEqualToIgnoringCase("latin1");
        parser.parse("USE db2;", tables);
        assertThat(parser.systemVariables().getVariable("character_set_database")).isEqualToIgnoringCase("latin2");
    }

    @Test
    @FixFor("DBZ-4661")
    public void shouldSupportCreateTableWithEncryption() {
        parser.parse(
                "CREATE TABLE `t_test_encrypted_test1` " +
                        "(`id` int(11) NOT NULL AUTO_INCREMENT) " +
                        "ENGINE=InnoDB DEFAULT CHARSET=utf8 `ENCRYPTED`=YES COMMENT 'MariaDb encrypted table'",
                tables);
        parser.parse(
                "CREATE TABLE `t_test_encrypted_test2` " +
                        "(`id` int(11) NOT NULL AUTO_INCREMENT) " +
                        "ENGINE=InnoDB DEFAULT CHARSET=utf8 `encrypted`=yes COMMENT 'MariaDb encrypted table'",
                tables);
        parser.parse(
                "CREATE TABLE `t_test_encrypted_test3` " +
                        "(`id` int(11) NOT NULL AUTO_INCREMENT) " +
                        "ENGINE=InnoDB DEFAULT CHARSET=utf8 ENCRYPTED=yes COMMENT 'MariaDb encrypted table'",
                tables);
        parser.parse(
                "CREATE TABLE `t_test_encrypted_test` " +
                        "(`id` int(11) NOT NULL AUTO_INCREMENT) " +
                        "ENGINE=InnoDB DEFAULT CHARSET=utf8 `encrypted`=YES COMMENT 'MariaDb encrypted table'",
                tables);
        parser.parse("CREATE TABLE `t_test_encryption` " +
                "(`id` int(11) NOT NULL AUTO_INCREMENT) " +
                "ENGINE=InnoDB DEFAULT CHARSET=utf8 ENCRYPTION='Y' COMMENT 'Mysql encrypted table';", tables);
        assertThat(parser.getParsingExceptionsFromWalker().size()).isEqualTo(0);
    }

    @Test
    @FixFor("DBZ-5201")
    public void shouldSupportMariaDbCurrentTimestamp() {
        String ddl = "CREATE TABLE data(id INT, bi BIGINT(20) NOT NULL DEFAULT unix_timestamp(), PRIMARY KEY (id))";
        parser.parse(ddl, tables);

        Table table = tables.forTable(new TableId(null, null, "data"));
        assertThat(table.columnWithName("id").isOptional()).isFalse();
        assertThat(table.columnWithName("id").hasDefaultValue()).isFalse();

        assertThat(table.columnWithName("bi").isOptional()).isFalse();
        assertThat(table.columnWithName("bi").hasDefaultValue()).isTrue();
        assertThat(getColumnSchema(table, "bi").defaultValue()).isNull();
    }

    @Test
    @FixFor("DBZ-4841")
    public void shouldProcessMariadbCreateIndex() {
        String createIndexDdl = "CREATE INDEX IF NOT EXISTS DX_DT_LAST_UPDATE ON patient(DT_LAST_UPDATE)\n"
                + "WAIT 100\n"
                + "KEY_BLOCK_SIZE=1024M\n"
                + "CLUSTERING =YES\n"
                + "USING RTREE\n"
                + "NOT IGNORED\n"
                + "ALGORITHM = NOCOPY\n"
                + "LOCK EXCLUSIVE";
        parser.parse(createIndexDdl, tables);
        assertThat(parser.getParsingExceptionsFromWalker().size()).isEqualTo(0);
    }

    @Test
    @FixFor("DBZ-4675")
    public void shouldSupportCreateTableWithCompressed() {
        parser.parse(
                "CREATE TABLE `my_table_page_compressed1` (\n" +
                        "`column1` bigint(20) NOT NULL,\n" +
                        "`column2` bigint(20) NOT NULL,\n" +
                        "`column3` bigint(20) NOT NULL,\n" +
                        "`column4` bigint(20) NOT NULL,\n" +
                        "`column5` bigint(20) NOT NULL,\n" +
                        "`column6` bigint(20) NOT NULL,\n" +
                        "`column7` bigint(20) NOT NULL,\n" +
                        "`column8` blob,\n" +
                        "`column9` varchar(64) DEFAULT NULL,\n" +
                        "PRIMARY KEY (`column1`),\n" +
                        "KEY `idx_my_index_column2` (`column2`)\n" +
                        ") ENGINE=InnoDB DEFAULT CHARSET=utf8 ROW_FORMAT=COMPRESSED `encrypted`=yes `page_compressed`=0",
                tables);
        parser.parse(
                "CREATE TABLE `my_table_page_compressed2` (\n" +
                        "`column1` bigint(20) NOT NULL" +
                        ") ENGINE=InnoDB DEFAULT CHARSET=utf8 ROW_FORMAT=COMPRESSED " +
                        "`encrypted`=yes `page_compressed`=1 `PAGE_COMPRESSION_LEVEL`=0",
                tables);
        parser.parse(
                "CREATE TABLE `my_table_page_compressed3` (\n" +
                        "`column1` bigint(20) NOT NULL" +
                        ") ENGINE=InnoDB DEFAULT CHARSET=utf8 ROW_FORMAT=COMPRESSED " +
                        "`encrypted`=yes page_compressed=1 `page_compression_level`=3",
                tables);
        parser.parse(
                "CREATE TABLE `my_table_page_compressed4` (\n" +
                        "`column1` bigint(20) NOT NULL" +
                        ") ENGINE=InnoDB DEFAULT CHARSET=utf8 ROW_FORMAT=COMPRESSED " +
                        "`encrypted`=yes `page_compressed`=0 PAGE_COMPRESSION_LEVEL=3",
                tables);
        assertThat(parser.getParsingExceptionsFromWalker().size()).isEqualTo(0);
    }

    @Test
    @FixFor("DBZ-3067")
    public void shouldParseIndex() {
        final String ddl1 = "USE db;"
                + "CREATE TABLE db.t1 (ID INTEGER PRIMARY KEY, val INTEGER, INDEX myidx(val));";
        final String ddl2 = "USE db;"
                + "CREATE OR REPLACE INDEX myidx on db.t1(val);";
        parser = getParser(listener, true);
        parser.parse(ddl1, tables);
        assertThat(tables.size()).isEqualTo(1);
        final Table table = tables.forTable(new TableId(null, "db", "t1"));
        assertThat(table).isNotNull();
        assertThat(table.columns()).hasSize(2);
        parser.parse(ddl2, tables);
        assertThat(tables.size()).isEqualTo(1);
        assertThat(parser.getParsingExceptionsFromWalker().size()).isEqualTo(0);
    }

    private void assertColumn(Table table, String name, String typeName, int jdbcType, int length,
                              String charsetName, boolean optional) {
        Column column = table.columnWithName(name);
        Assertions.assertThat(column.name()).isEqualTo(name);
        Assertions.assertThat(column.typeName()).isEqualTo(typeName);
        Assertions.assertThat(column.jdbcType()).isEqualTo(jdbcType);
        Assertions.assertThat(column.length()).isEqualTo(length);
        Assertions.assertThat(column.charsetName()).isEqualTo(charsetName);
        assertFalse(column.scale().isPresent());
        Assertions.assertThat(column.isOptional()).isEqualTo(optional);
        Assertions.assertThat(column.isGenerated()).isFalse();
        Assertions.assertThat(column.isAutoIncremented()).isFalse();
    }

    private void assertColumn(Table table, String name, String typeName, int jdbcType, int length, int scale,
                              boolean optional, boolean generated, boolean autoIncremented) {
        Column column = table.columnWithName(name);
        Assertions.assertThat(column.name()).isEqualTo(name);
        Assertions.assertThat(column.typeName()).isEqualTo(typeName);
        Assertions.assertThat(column.jdbcType()).isEqualTo(jdbcType);
        Assertions.assertThat(column.length()).isEqualTo(length);
        if (scale == Column.UNSET_INT_VALUE) {
            assertFalse(column.scale().isPresent());
        }
        else {
            Assertions.assertThat(column.scale().get()).isEqualTo(scale);
        }
        Assertions.assertThat(column.isOptional()).isEqualTo(optional);
        Assertions.assertThat(column.isGenerated()).isEqualTo(generated);
        Assertions.assertThat(column.isAutoIncremented()).isEqualTo(autoIncremented);
    }

    private void assertColumn(Table table, String name, String typeName, int jdbcType, int length, int scale,
                              boolean optional, boolean generated, boolean autoIncremented,
                              boolean hasDefaultValue, Object defaultValue) {
        Column column = table.columnWithName(name);
        Assertions.assertThat(column.name()).isEqualTo(name);
        Assertions.assertThat(column.typeName()).isEqualTo(typeName);
        Assertions.assertThat(column.jdbcType()).isEqualTo(jdbcType);
        Assertions.assertThat(column.length()).isEqualTo(length);
        if (scale == Column.UNSET_INT_VALUE) {
            assertFalse(column.scale().isPresent());
        }
        else {
            Assertions.assertThat(column.scale().get()).isEqualTo(scale);
        }
        Assertions.assertThat(column.isOptional()).isEqualTo(optional);
        Assertions.assertThat(column.isGenerated()).isEqualTo(generated);
        Assertions.assertThat(column.isAutoIncremented()).isEqualTo(autoIncremented);
        Assertions.assertThat(column.hasDefaultValue()).isEqualTo(hasDefaultValue);
        Assertions.assertThat(getColumnSchema(table, name).defaultValue()).isEqualTo(defaultValue);
    }

    @Test
    @FixFor("debezium/dbz#3343")
    public void shouldParseCompressedColumns() {
        parser = getParser(listener, false, true);
        // The attribute follows the data type, with an optional compression method
        parser.parse("CREATE TABLE db1.c (id INT PRIMARY KEY, t TEXT COMPRESSED, z TEXT COMPRESSED=zlib, "
                + "v VARCHAR(10) COMPRESSED CHARACTER SET latin1, vb VARBINARY(10) COMPRESSED, b BLOB COMPRESSED, "
                + "l LONG VARCHAR COMPRESSED CHARACTER SET latin1, j JSON COMPRESSED, "
                + "n TEXT COMPRESSED NOT NULL DEFAULT 'x' COMMENT 'note', nv NATIONAL VARCHAR(10) COMPRESSED BINARY, "
                + "nc NCHAR VARCHAR(10) COMPRESSED=zlib BINARY, ncv NATIONAL CHAR VARYING(10) COMPRESSED)", tables);
        // Older versions such as MariaDB 11.4 also accept it after other column attributes
        parser.parse("CREATE TABLE db1.d (id INT PRIMARY KEY, a TEXT CHARACTER SET utf8mb4 COMPRESSED, "
                + "b VARCHAR(10) BINARY COMPRESSED, c TEXT NOT NULL COMPRESSED, d TEXT DEFAULT 'x' COMPRESSED)", tables);
        parser.parse("ALTER TABLE db1.c ADD COLUMN a TEXT COMPRESSED, MODIFY COLUMN v VARCHAR(20) COMPRESSED, "
                + "CHANGE COLUMN b b2 MEDIUMBLOB COMPRESSED, ADD COLUMN na NATIONAL VARCHAR(10) COMPRESSED BINARY", tables);

        final Table c = tables.forTable(new TableId("db1", null, "c"));
        assertThat(c.retrieveColumnNames()).containsExactly("id", "t", "z", "v", "vb", "b2", "l", "j", "n", "nv", "nc", "ncv", "a", "na");
        assertThat(c.columnWithName("t").typeName()).isEqualTo("TEXT");
        assertThat(c.columnWithName("v").typeName()).isEqualTo("VARCHAR");
        assertThat(c.columnWithName("v").length()).isEqualTo(20);
        assertThat(c.columnWithName("vb").typeName()).isEqualTo("VARBINARY");
        assertThat(c.columnWithName("b2").typeName()).isEqualTo("MEDIUMBLOB");
        assertThat(c.columnWithName("l").charsetName()).isEqualTo("latin1");
        assertThat(c.columnWithName("j").typeName()).isEqualTo("JSON");
        final Column n = c.columnWithName("n");
        assertThat(n.isOptional()).isFalse();
        assertThat(n.defaultValueExpression()).contains("x");
        assertThat(n.comment()).isEqualTo("note");
        assertThat(c.columnWithName("nv").length()).isEqualTo(10);
        assertThat(c.columnWithName("ncv").length()).isEqualTo(10);

        final Table d = tables.forTable(new TableId("db1", null, "d"));
        assertThat(d.retrieveColumnNames()).containsExactly("id", "a", "b", "c", "d");
        assertThat(d.columnWithName("a").charsetName()).isEqualTo("utf8mb4");
        assertThat(d.columnWithName("c").isOptional()).isFalse();
        assertThat(d.columnWithName("d").defaultValueExpression()).contains("x");
    }

    private Schema getColumnSchema(Table table, String column) {
        TableSchema schema = tableSchemaBuilder.create(new DefaultTopicNamingStrategy(properties), table, null, null, null);
        return schema.getEnvelopeSchema().schema().field("after").schema().field(column).schema();
    }
}
