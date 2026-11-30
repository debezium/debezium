/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.sql.Types;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

import jakarta.validation.constraints.NotNull;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import io.debezium.connector.oracle.antlr.OracleDdlParser;
import io.debezium.connector.oracle.jdbc.OracleDatabaseSettings;
import io.debezium.connector.oracle.relational.OracleColumn;
import io.debezium.connector.oracle.relational.OracleRelationalMetadataFactory;
import io.debezium.connector.oracle.relational.OracleTable;
import io.debezium.connector.oracle.util.TestHelper;
import io.debezium.doc.FixFor;
import io.debezium.relational.Column;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import io.debezium.relational.Tables;
import io.debezium.relational.ddl.DdlChanges;
import io.debezium.relational.ddl.DdlParserListener;
import io.debezium.text.ParsingException;
import io.debezium.util.IoUtil;

import oracle.jdbc.OracleTypes;
import oracle.sql.CharacterSet;

/**
 * This is the test suite for Oracle Antlr parser unit testing
 */
public class OracleDdlParserTest {

    private static final String TABLE_NAME = "TEST";
    private static final String PDB_NAME = "ORCLPDB1";

    private OracleDdlParser parser;
    private Tables tables;

    @BeforeEach
    void setUp() {
        final OracleConnectorConfig config = new OracleConnectorConfig(TestHelper.defaultConfig().build());
        parser = new OracleDdlParser(true, null, config.getTableFilters().dataCollectionFilter());
        tables = new Tables(false, config);
    }

    @Test
    void shouldParseCreateAndAlterTable() throws Exception {
        final String createStatement = IoUtil.read(IoUtil.getResourceAsStream("ddl/create_table.sql", null, getClass(), null, null));
        Objects.requireNonNull(createStatement);
        parser.setCurrentDatabase(PDB_NAME);
        parser.setCurrentSchema("DEBEZIUM");
        parser.parse(createStatement, tables);
        Table table = tables.forTable(new TableId(PDB_NAME, "DEBEZIUM", TABLE_NAME));

        assertThat(tables.size()).isEqualTo(1);
        assertThat(table.retrieveColumnNames()).containsExactly("ID", "COL1", "COL2", "COL3", "COL4", "COL5", "COL6", "COL7", "COL8", "COL9", "COL10", "COL11", "COL12",
                "COL13");
        // ID, primary key
        assertThat(table.columnWithName("ID").position()).isEqualTo(1);
        assertThat(table.isPrimaryKeyColumn("ID"));
        testColumn(table, "ID", false, Types.NUMERIC, "NUMBER", 19, 0, false, null);
        // number(4,2)
        testColumn(table, "COL1", true, Types.NUMERIC, "NUMBER", 4, 2, true, null);
        // varchar2(255) default 'debezium'
        testColumn(table, "COL2", false, Types.VARCHAR, "VARCHAR2", 255, null, true, "debezium");
        // nvarchar2(255)
        testColumn(table, "COL3", false, Types.NVARCHAR, "NVARCHAR2", 255, null, false, null);
        // char(4)
        testColumn(table, "COL4", true, Types.CHAR, "CHAR", 4, null, true, null);
        // nchar(4)
        testColumn(table, "COL5", true, Types.NCHAR, "NCHAR", 4, 0, true, null);
        // float(126)
        testColumn(table, "COL6", true, Types.FLOAT, "FLOAT", 126, 0, true, null);
        // date
        testColumn(table, "COL7", true, Types.TIMESTAMP, "DATE", -1, null, true, null);
        // timestamp
        testColumn(table, "COL8", true, Types.TIMESTAMP, "TIMESTAMP", 6, null, true, null);
        // blob
        testColumn(table, "COL9", true, Types.BLOB, "BLOB", -1, null, true, null);
        // clob
        testColumn(table, "COL10", true, Types.CLOB, "CLOB", -1, null, true, null);
        // sdo_geometry
        testColumn(table, "col11", true, Types.STRUCT, "MDSYS.SDO_GEOMETRY", -1, null, true, null);
        // number(1,0)
        testColumn(table, "col12", true, Types.NUMERIC, "NUMBER", 1, 0, true, null);
        // date
        testColumn(table, "col13", false, Types.TIMESTAMP, "DATE", -1, null, false, null);

        String ddl = "alter table " + TABLE_NAME + " add (col21 varchar2(20), col22 number(19));";
        parser.parse(ddl, tables);
        Table alteredTable = tables.forTable(new TableId(PDB_NAME, "DEBEZIUM", TABLE_NAME));
        assertThat(alteredTable.retrieveColumnNames()).containsExactly("ID", "COL1", "COL2", "COL3", "COL4", "COL5", "COL6", "COL7", "COL8", "COL9", "COL10", "COL11",
                "COL12", "COL13",
                "COL21",
                "COL22");
        // varchar2(255)
        testColumn(alteredTable, "COL21", true, Types.VARCHAR, "VARCHAR2", 20, null, true, null);
        testColumn(alteredTable, "COL22", true, Types.NUMERIC, "NUMBER", 19, 0, true, null);

        ddl = "alter table " + TABLE_NAME + " add col23 varchar2(20);";
        try {
            parser.parse(ddl, tables);
        }
        catch (Exception e) {
            // Although parenthesis are optional for Oracle, but must be presented to be parsed, Antlr source error?
            assertThat(e.getMessage().contains("no viable alternative at input"));
        }
        ddl = "alter table " + TABLE_NAME + " add (col23 varchar2(20) not null);";
        parser.parse(ddl, tables);
        alteredTable = tables.forTable(new TableId(PDB_NAME, "DEBEZIUM", TABLE_NAME));
        assertThat(alteredTable.retrieveColumnNames()).containsExactly("ID", "COL1", "COL2", "COL3", "COL4", "COL5", "COL6", "COL7", "COL8", "COL9", "COL10", "COL11",
                "COL12", "COL13",
                "COL21",
                "COL22", "COL23");
        testColumn(alteredTable, "COL23", false, Types.VARCHAR, "VARCHAR2", 20, null, false, null);

        ddl = "alter table " + TABLE_NAME + " drop (col22, col23);";
        parser.parse(ddl, tables);
        alteredTable = tables.forTable(new TableId(PDB_NAME, "DEBEZIUM", TABLE_NAME));
        assertThat(alteredTable.retrieveColumnNames()).containsExactly("ID", "COL1", "COL2", "COL3", "COL4", "COL5", "COL6", "COL7", "COL8", "COL9", "COL10", "COL11",
                "COL12", "COL13",
                "COL21");

        ddl = "drop table " + TABLE_NAME + ";";
        parser.parse(ddl, tables);
        assertThat(tables.size()).isZero();

        // todo
        ddl = "drop table " + TABLE_NAME + " cascade constrains purge;";
        ddl = "ALTER TABLE " + TABLE_NAME + " ADD CONSTRAINT FKB97209E040C4205 FOREIGN KEY (col1) REFERENCES debezium_ref(ID);";
        ddl = "ALTER TABLE " + TABLE_NAME + " MODIFY COL1 varchar2(50) not null;";
    }

    /**
     * this is original test by Gunnar Morling
     */
    @Test
    void shouldParseCreateTable() {
        parser = new OracleDdlParser(true, false, true, null, Tables.TableFilter.includeAll());
        parser.setCurrentDatabase(PDB_NAME);
        parser.setCurrentSchema("DEBEZIUM");

        String CREATE_SIMPLE_TABLE = "create table debezium.customer (" +
                "  id int not null, " +
                "  name varchar2(1000), " +
                "  score decimal(6, 2), " +
                "  registered date, " +
                "  primary key (id)" +
                ");";
        parser.parse(CREATE_SIMPLE_TABLE, tables);
        // parse column comment
        String[] COMMENT_ON_COLUMNS = new String[]{ "comment on column debezium.customer.id is 'pk'",
                "comment on column customer.name is 'the name'",
                "comment on column customer.score is 'the score'",
                "comment on column customer.registered is 'registered date'" };
        for (String comment : COMMENT_ON_COLUMNS) {
            parser.parse(comment, tables);
        }
        // parse table comment
        String COMMENT_ON_TABLE = "comment on table debezium.customer is 'this is customer table'";
        parser.parse(COMMENT_ON_TABLE, tables);
        Table table = tables.forTable(new TableId(PDB_NAME, "DEBEZIUM", "CUSTOMER"));

        assertThat(table).isNotNull();

        Column id = table.columnWithName("ID");
        assertThat(id.isOptional()).isFalse();
        assertThat(id.jdbcType()).isEqualTo(Types.NUMERIC);
        assertThat(id.typeName()).isEqualTo("NUMBER");
        assertThat(id.comment()).isEqualTo("pk");

        final Column name = table.columnWithName("NAME");
        assertThat(name.isOptional()).isTrue();
        assertThat(name.jdbcType()).isEqualTo(Types.VARCHAR);
        assertThat(name.typeName()).isEqualTo("VARCHAR2");
        assertThat(name.length()).isEqualTo(1000);
        assertThat(name.comment()).isEqualTo("the name");

        final Column score = table.columnWithName("SCORE");
        assertThat(score.isOptional()).isTrue();
        assertThat(score.jdbcType()).isEqualTo(Types.NUMERIC);
        assertThat(score.typeName()).isEqualTo("NUMBER");
        assertThat(score.length()).isEqualTo(6);
        assertThat(score.scale().get()).isEqualTo(2);
        assertThat(score.comment()).isEqualTo("the score");

        assertThat(table.columns()).hasSize(4);
        assertThat(table.isPrimaryKeyColumn("ID"));

        assertThat(table.comment()).isEqualTo("this is customer table");
    }

    @Test
    void testParsingMultiStatementTableMetadataResult() throws Exception {
        parser.setCurrentDatabase(PDB_NAME);
        parser.setCurrentSchema("IDENTITYDB");

        String MULTI_STATEMENT_DDL = "  CREATE TABLE \"IDENTITYDB\".\"CHANGE_NUMBERS\"\n" +
                "   (    \"CHANGE_NO\" NUMBER(*,0) NOT NULL ENABLE,\n" +
                "    \"SOURCE_INFO\" VARCHAR2(128) NOT NULL ENABLE,\n" +
                "    \"CHANGED_TIME\" TIMESTAMP (6) DEFAULT SYSDATE,\n" +
                "    \"ENTITY_TYPE\" VARCHAR2(36) NOT NULL ENABLE,\n" +
                "    \"ORGANIZATIONID\" VARCHAR2(36),\n" +
                "    \"PROCESSED\" NUMBER(1,0) DEFAULT 1 NOT NULL ENABLE,\n" +
                "    \"TRACKING_ID\" VARCHAR2(256) NOT NULL ENABLE,\n" +
                "    \"EXPIRY_TIME\" TIMESTAMP (6),\n" +
                "    \"ACTOR\" VARCHAR2(36),\n" +
                "    \"ENTITY_ID\" VARCHAR2(36)\n" +
                "   )\n" +
                "  PARTITION BY RANGE (\"EXPIRY_TIME\") INTERVAL (NUMTODSINTERVAL(7, 'DAY'))\n" +
                "  SUBPARTITION BY HASH (\"CHANGE_NO\")\n" +
                "  SUBPARTITIONS 16\n" +
                " (PARTITION \"SYS_P44414\"  VALUES LESS THAN (TIMESTAMP' 2021-07-06 00:00:00')\n" +
                " ( SUBPARTITION \"SYS_SUBP44398\" ,\n" +
                "  SUBPARTITION \"SYS_SUBP44399\" ,\n" +
                "  SUBPARTITION \"SYS_SUBP44400\" ,\n" +
                "  SUBPARTITION \"SYS_SUBP44401\" ,\n" +
                "  SUBPARTITION \"SYS_SUBP44402\" ,\n" +
                "  SUBPARTITION \"SYS_SUBP44403\" ,\n" +
                "  SUBPARTITION \"SYS_SUBP44404\" ,\n" +
                "  SUBPARTITION \"SYS_SUBP44405\" ,\n" +
                "  SUBPARTITION \"SYS_SUBP44406\" ,\n" +
                "  SUBPARTITION \"SYS_SUBP44407\" ,\n" +
                "  SUBPARTITION \"SYS_SUBP44408\" ,\n" +
                "  SUBPARTITION \"SYS_SUBP44409\" ,\n" +
                "  SUBPARTITION \"SYS_SUBP44410\" ,\n" +
                "  SUBPARTITION \"SYS_SUBP44411\" ,\n" +
                "  SUBPARTITION \"SYS_SUBP44412\" ,\n" +
                "  SUBPARTITION \"SYS_SUBP44413\" ) );\n" +
                "  CREATE UNIQUE INDEX \"IDENTITYDB\".\"IDX_CHANGENUMBERS_PK\" ON \"IDENTITYDB\".\"CHANGE_NUMBERS\" (\"CHANGE_NO\", \"EXPIRY_TIME\")\n" +
                "   LOCAL\n" +
                " (PARTITION \"SYS_P44414\" NOCOMPRESS\n" +
                " ( SUBPARTITION \"SYS_SUBP44398\" ,\n" +
                "  SUBPARTITION \"SYS_SUBP44399\" ,\n" +
                "  SUBPARTITION \"SYS_SUBP44400\" ,\n" +
                "  SUBPARTITION \"SYS_SUBP44401\" ,\n" +
                "  SUBPARTITION \"SYS_SUBP44402\" ,\n" +
                "  SUBPARTITION \"SYS_SUBP44403\" ,\n" +
                "  SUBPARTITION \"SYS_SUBP44404\" ,\n" +
                "  SUBPARTITION \"SYS_SUBP44405\" ,\n" +
                "  SUBPARTITION \"SYS_SUBP44406\" ,\n" +
                "  SUBPARTITION \"SYS_SUBP44407\" ,\n" +
                "  SUBPARTITION \"SYS_SUBP44408\" ,\n" +
                "  SUBPARTITION \"SYS_SUBP44409\" ,\n" +
                "  SUBPARTITION \"SYS_SUBP44410\" ,\n" +
                "  SUBPARTITION \"SYS_SUBP44411\" ,\n" +
                "  SUBPARTITION \"SYS_SUBP44412\" ,\n" +
                "  SUBPARTITION \"SYS_SUBP44413\" ) );\n" +
                "ALTER TABLE \"IDENTITYDB\".\"CHANGE_NUMBERS\" ADD CONSTRAINT \"IDX_CHANGENUMBERS_PK\" PRIMARY KEY (\"CHANGE_NO\", \"EXPIRY_TIME\")\n" +
                "  USING INDEX \"IDENTITYDB\".\"IDX_CHANGENUMBERS_PK\"  ENABLE NOVALIDATE;";

        final DdlChanges changes = parser.parse(MULTI_STATEMENT_DDL, tables);

        final List<DdlParserListener.EventType> eventTypes = new ArrayList<>();
        changes.getEventsByDatabase((String dbName, List<DdlParserListener.Event> events) -> {
            events.forEach(event -> eventTypes.add(event.type()));
        });
        assertThat(eventTypes).containsExactly(DdlParserListener.EventType.CREATE_TABLE, DdlParserListener.EventType.ALTER_TABLE);

        Table table = tables.forTable(new TableId(PDB_NAME, "IDENTITYDB", "CHANGE_NUMBERS"));
        List<String> columnNames = table.retrieveColumnNames();
        assertThat(columnNames).contains("CHANGE_NO", "SOURCE_INFO", "CHANGED_TIME", "ENTITY_TYPE", "ORGANIZATIONID", "PROCESSED", "TRACKING_ID", "EXPIRY_TIME", "ACTOR",
                "ENTITY_ID");
        assertThat(table.primaryKeyColumnNames()).containsExactly("CHANGE_NO", "EXPIRY_TIME");
    }

    @Test
    @FixFor("DBZ-4135")
    public void shouldParseAlterTableAddColumnStatement() throws Exception {
        parser.setCurrentDatabase(PDB_NAME);
        parser.setCurrentSchema("SCOTT");

        Table table = OracleRelationalMetadataFactory.INSTANCE.tableEditor()
                .tableId(new TableId(PDB_NAME, "SCOTT", "T_DBZ_TEST1"))
                .addColumn(OracleRelationalMetadataFactory.INSTANCE.columnEditor().name("ID").create())
                .create();
        tables.overwriteTable(table);

        String SQL = "ALTER TABLE \"SCOTT\".\"T_DBZ_TEST1\" ADD T_VARCHAR2 VARCHAR2(20);";

        final DdlChanges changes = parser.parse(SQL, tables);
        final List<DdlParserListener.EventType> eventTypes = new ArrayList<>();
        changes.getEventsByDatabase((String dbName, List<DdlParserListener.Event> events) -> {
            events.forEach(event -> eventTypes.add(event.type()));
        });
        assertThat(eventTypes).containsExactly(DdlParserListener.EventType.ALTER_TABLE);

        table = tables.forTable(new TableId(PDB_NAME, "SCOTT", "T_DBZ_TEST1"));
        assertThat(table).isInstanceOf(OracleTable.class);
        assertThat(table.columns()).allMatch(OracleColumn.class::isInstance);
        List<String> columnNames = table.retrieveColumnNames();
        assertThat(columnNames).contains("ID", "T_VARCHAR2");
        assertThat(table.columnWithName("T_VARCHAR2").typeName()).isEqualTo("VARCHAR2");
        assertThat(table.columnWithName("T_VARCHAR2").length()).isEqualTo(20);
    }

    @Test
    @FixFor("DBZ-4135")
    public void shouldParseAlterTableModifyColumnStatement() throws Exception {
        parser.setCurrentDatabase(PDB_NAME);
        parser.setCurrentSchema("SCOTT");

        Table table = OracleRelationalMetadataFactory.INSTANCE.tableEditor()
                .tableId(new TableId(PDB_NAME, "SCOTT", "T_DBZ_TEST1"))
                .addColumn(OracleRelationalMetadataFactory.INSTANCE.columnEditor().name("ID").create())
                .addColumn(OracleRelationalMetadataFactory.INSTANCE.columnEditor().name("T_VARCHAR2").type("VARCHAR2").length(10).create())
                .create();
        tables.overwriteTable(table);

        String SQL = "ALTER TABLE \"SCOTT\".\"T_DBZ_TEST1\" MODIFY T_VARCHAR2 VARCHAR2(20);";

        final DdlChanges changes = parser.parse(SQL, tables);
        final List<DdlParserListener.EventType> eventTypes = new ArrayList<>();
        changes.getEventsByDatabase((String dbName, List<DdlParserListener.Event> events) -> {
            events.forEach(event -> eventTypes.add(event.type()));
        });
        assertThat(eventTypes).containsExactly(DdlParserListener.EventType.ALTER_TABLE);

        table = tables.forTable(new TableId(PDB_NAME, "SCOTT", "T_DBZ_TEST1"));
        assertThat(table).isInstanceOf(OracleTable.class);
        assertThat(table.columns()).allMatch(OracleColumn.class::isInstance);
        List<String> columnNames = table.retrieveColumnNames();
        assertThat(columnNames).contains("ID", "T_VARCHAR2");
        assertThat(table.columnWithName("T_VARCHAR2").typeName()).isEqualTo("VARCHAR2");
        assertThat(table.columnWithName("T_VARCHAR2").length()).isEqualTo(20);
    }

    @Test
    @FixFor("DBZ-4135")
    public void shouldParseAlterTableDropColumnStatement() throws Exception {
        parser.setCurrentDatabase(PDB_NAME);
        parser.setCurrentSchema("SCOTT");

        Table table = OracleRelationalMetadataFactory.INSTANCE.tableEditor()
                .tableId(new TableId(PDB_NAME, "SCOTT", "T_DBZ_TEST1"))
                .addColumn(OracleRelationalMetadataFactory.INSTANCE.columnEditor().name("ID").create())
                .addColumn(OracleRelationalMetadataFactory.INSTANCE.columnEditor().name("T_VARCHAR2").type("VARCHAR2").length(10).create())
                .create();
        tables.overwriteTable(table);

        String SQL = "ALTER TABLE \"SCOTT\".\"T_DBZ_TEST1\" DROP COLUMN T_VARCHAR2";

        final DdlChanges changes = parser.parse(SQL, tables);
        final List<DdlParserListener.EventType> eventTypes = new ArrayList<>();
        changes.getEventsByDatabase((String dbName, List<DdlParserListener.Event> events) -> {
            events.forEach(event -> eventTypes.add(event.type()));
        });
        assertThat(eventTypes).containsExactly(DdlParserListener.EventType.ALTER_TABLE);

        table = tables.forTable(new TableId(PDB_NAME, "SCOTT", "T_DBZ_TEST1"));
        assertThat(table).isInstanceOf(OracleTable.class);
        assertThat(table.columns()).allMatch(OracleColumn.class::isInstance);
        List<String> columnNames = table.retrieveColumnNames();
        assertThat(columnNames).contains("ID");
    }

    @Test
    @FixFor("DBZ-4240")
    public void shouldParseNumberAsteriskWithDefaultPrecision() throws Exception {
        parser.setCurrentDatabase(PDB_NAME);
        parser.setCurrentSchema("SCOTT");

        String SQL = "CREATE TABLE \"SCOTT\".\"ASTERISK_TEST\" (ID NUMBER(*,0) NOT NULL)";

        DdlChanges changes = parser.parse(SQL, tables);
        List<DdlParserListener.EventType> eventTypes = getEventTypesFromChanges(changes);
        assertThat(eventTypes).containsExactly(DdlParserListener.EventType.CREATE_TABLE);

        Table table = tables.forTable(new TableId(PDB_NAME, "SCOTT", "ASTERISK_TEST"));
        assertThat(table.columnWithName("ID").length()).isEqualTo(38);
        assertThat(table.columnWithName("ID").scale().get()).isEqualTo(0);
        assertThat(table.columnWithName("ID").isOptional()).isFalse();

        // Reset changes
        changes.reset();

        SQL = "ALTER TABLE \"SCOTT\".\"ASTERISK_TEST\" MODIFY (ID NUMBER(*,0) NULL);";

        changes = parser.parse(SQL, tables);
        eventTypes = getEventTypesFromChanges(changes);
        assertThat(eventTypes).containsExactly(DdlParserListener.EventType.ALTER_TABLE);

        table = tables.forTable(new TableId(PDB_NAME, "SCOTT", "ASTERISK_TEST"));
        assertThat(table.columnWithName("ID").length()).isEqualTo(38);
        assertThat(table.columnWithName("ID").scale().get()).isEqualTo(0);
        assertThat(table.columnWithName("ID").isOptional()).isTrue();
    }

    @Test
    @FixFor("debezium/dbz#2853")
    public void shouldParseNumberAsteriskWithScale() throws Exception {
        parser.setCurrentDatabase(PDB_NAME);
        parser.setCurrentSchema("SCOTT");

        String SQL = "CREATE TABLE \"SCOTT\".\"ASTERISK_SCALE_TEST\" (ID NUMBER(*,8), ID2 NUMBER(*,-2), ID3 NUMBER(*), ID4 NUMBER(10,-2))";

        DdlChanges changes = parser.parse(SQL, tables);
        List<DdlParserListener.EventType> eventTypes = getEventTypesFromChanges(changes);
        assertThat(eventTypes).containsExactly(DdlParserListener.EventType.CREATE_TABLE);

        Table table = tables.forTable(new TableId(PDB_NAME, "SCOTT", "ASTERISK_SCALE_TEST"));
        assertThat(table.columnWithName("ID").length()).isEqualTo(38);
        assertThat(table.columnWithName("ID").scale().get()).isEqualTo(8);
        assertThat(table.columnWithName("ID2").length()).isEqualTo(38);
        assertThat(table.columnWithName("ID2").scale().get()).isEqualTo(-2);
        assertThat(table.columnWithName("ID3").length()).isEqualTo(38);
        assertThat(table.columnWithName("ID3").scale().get()).isEqualTo(0);
        assertThat(table.columnWithName("ID4").length()).isEqualTo(10);
        assertThat(table.columnWithName("ID4").scale().get()).isEqualTo(-2);

        // Reset changes
        changes.reset();

        SQL = "ALTER TABLE \"SCOTT\".\"ASTERISK_SCALE_TEST\" MODIFY (ID3 NUMBER(*,4));";

        changes = parser.parse(SQL, tables);
        eventTypes = getEventTypesFromChanges(changes);
        assertThat(eventTypes).containsExactly(DdlParserListener.EventType.ALTER_TABLE);

        table = tables.forTable(new TableId(PDB_NAME, "SCOTT", "ASTERISK_SCALE_TEST"));
        assertThat(table.columnWithName("ID3").length()).isEqualTo(38);
        assertThat(table.columnWithName("ID3").scale().get()).isEqualTo(4);
    }

    @Test
    @FixFor("DBZ-4976")
    public void shouldParseAlterTableWithoutDatatypeContextClause() throws Exception {
        parser.setCurrentDatabase(PDB_NAME);
        parser.setCurrentSchema("SCOTT");

        String SQL = "CREATE TABLE \"SCOTT\".\"DBZ4976\" (ID NUMBER, NAME VARCHAR2(1) DEFAULT ('0'))";

        // Get the create table changes & reset
        // We're not worried about this specific phase of the schema evolution
        DdlChanges changes = parser.parse(SQL, tables);
        changes.reset();

        SQL = "ALTER TABLE \"SCOTT\".\"DBZ4976\" MODIFY NAME DEFAULT NULL";

        changes = parser.parse(SQL, tables);
        List<DdlParserListener.EventType> eventTypes = getEventTypesFromChanges(changes);
        assertThat(eventTypes).containsExactly(DdlParserListener.EventType.ALTER_TABLE);

        Table table = tables.forTable(new TableId(PDB_NAME, "SCOTT", "DBZ4976"));
        assertThat(table.columnWithName("NAME").length()).isEqualTo(1);
        assertThat(table.columnWithName("NAME").hasDefaultValue()).isTrue();
        assertThat(table.columnWithName("NAME").defaultValueExpression()).isEqualTo(Optional.of("NULL"));
    }

    @Test
    @FixFor("DBZ-5390")
    public void shouldParseCheckConstraint() throws Exception {
        parser.setCurrentDatabase(PDB_NAME);
        parser.setCurrentSchema("SCOTT");

        String SQL = "CREATE TABLE \"SCOTT\".\"ASTERISK_TEST\" ( \"PID\" int, \"DEPT\" varchar(50), constraint \"CK_DEPT\" check(\"DEPT\" IN('IT','sales','manager')))";

        DdlChanges changes = parser.parse(SQL, tables);
        List<DdlParserListener.EventType> eventTypes = getEventTypesFromChanges(changes);
        assertThat(eventTypes).containsExactly(DdlParserListener.EventType.CREATE_TABLE);

        Table table = tables.forTable(new TableId(PDB_NAME, "SCOTT", "ASTERISK_TEST"));
        assertThat(table.columns().size()).isEqualTo(2);
    }

    @Test
    @FixFor("DBZ-8700")
    public void shouldNotResetColumnScaleWhenColumnTypeIsNotChanged() throws Exception {
        parser.setCurrentDatabase(PDB_NAME);
        parser.setCurrentSchema("SCOTT");

        String SQL = "CREATE TABLE \"SCOTT\".\"TEST\" (id NUMBER(4) PRIMARY KEY, name VARCHAR2(20), a_number_20 NUMBER(20))";

        DdlChanges changes = parser.parse(SQL, tables);
        List<DdlParserListener.EventType> eventTypes = getEventTypesFromChanges(changes);
        assertThat(eventTypes).containsExactly(DdlParserListener.EventType.CREATE_TABLE);

        Table table = tables.forTable(new TableId(PDB_NAME, "SCOTT", "TEST"));
        assertThat(table.columnWithName("A_NUMBER_20").length()).isEqualTo(20);
        assertThat(table.columnWithName("A_NUMBER_20").scale().orElse(null)).isEqualTo(0);
        changes.reset();

        SQL = "ALTER TABLE \"SCOTT\".\"TEST\" MODIFY A_NUMBER_20 DEFAULT 1;";

        changes = parser.parse(SQL, tables);
        eventTypes = getEventTypesFromChanges(changes);
        assertThat(eventTypes).containsExactly(DdlParserListener.EventType.ALTER_TABLE);

        table = tables.forTable(new TableId(PDB_NAME, "SCOTT", "TEST"));
        assertThat(table.columnWithName("A_NUMBER_20").length()).isEqualTo(20);
        assertThat(table.columnWithName("A_NUMBER_20").scale().orElse(null)).isEqualTo(0);
    }

    @Test
    @FixFor("DBZ-9505")
    public void shouldAdjustPrimaryKeyColumnsOnAlterTableStatements() throws Exception {
        parser.setCurrentDatabase(PDB_NAME);
        parser.setCurrentSchema("SCOTT");

        String SQL = "CREATE TABLE \"SCOTT\".\"TEST\" (id NUMBER(9,0) PRIMARY KEY, org_id NUMERIC(9,0), NAME varchar2(50))";

        DdlChanges changes = parser.parse(SQL, tables);
        List<DdlParserListener.EventType> eventTypes = getEventTypesFromChanges(changes);
        assertThat(eventTypes).containsExactly(DdlParserListener.EventType.CREATE_TABLE);

        Table table = tables.forTable(new TableId(PDB_NAME, "SCOTT", "TEST"));
        assertThat(table.columns()).hasSize(3);
        assertThat(table.primaryKeyColumnNames()).containsExactly("ID");

        changes.reset();

        SQL = "ALTER TABLE \"SCOTT\".\"TEST\" DROP PRIMARY KEY";

        changes = parser.parse(SQL, tables);
        eventTypes = getEventTypesFromChanges(changes);
        assertThat(eventTypes).containsExactly(DdlParserListener.EventType.ALTER_TABLE);

        table = tables.forTable(new TableId(PDB_NAME, "SCOTT", "TEST"));
        assertThat(table.columns()).hasSize(3);
        assertThat(table.primaryKeyColumns()).isEmpty();

        changes.reset();

        SQL = "ALTER TABLE \"SCOTT\".\"TEST\" ADD PRIMARY KEY (id, org_id)";

        changes = parser.parse(SQL, tables);
        eventTypes = getEventTypesFromChanges(changes);
        assertThat(eventTypes).containsExactly(DdlParserListener.EventType.ALTER_TABLE);

        table = tables.forTable(new TableId(PDB_NAME, "SCOTT", "TEST"));
        assertThat(table.columns()).hasSize(3);
        assertThat(table.primaryKeyColumnNames()).containsExactly("ID", "ORG_ID");

        changes.reset();

        SQL = "ALTER TABLE \"SCOTT\".\"TEST\" ADD CONSTRAINT pk_contraint PRIMARY KEY(id)";

        changes = parser.parse(SQL, tables);
        eventTypes = getEventTypesFromChanges(changes);
        assertThat(eventTypes).containsExactly(DdlParserListener.EventType.ALTER_TABLE);

        table = tables.forTable(new TableId(PDB_NAME, "SCOTT", "TEST"));
        assertThat(table.columns()).hasSize(3);
        assertThat(table.primaryKeyColumnNames()).containsExactly("ID");
    }

    @Test
    @FixFor("dbz#2405")
    public void shouldParseAlterTableAddColumnWithOutOfLineConstraint() throws Exception {
        parser.setCurrentDatabase(PDB_NAME);
        parser.setCurrentSchema("SCOTT");

        String SQL = "CREATE TABLE \"SCOTT\".\"TEST\" (id NUMBER(10) PRIMARY KEY)";

        DdlChanges changes = parser.parse(SQL, tables);
        List<DdlParserListener.EventType> eventTypes = getEventTypesFromChanges(changes);
        assertThat(eventTypes).containsExactly(DdlParserListener.EventType.CREATE_TABLE);

        changes.reset();

        SQL = "ALTER TABLE \"SCOTT\".\"TEST\" ADD (C1 NUMBER(10), CONSTRAINT CHK_C1 CHECK (C1 >= 0))";

        changes = parser.parse(SQL, tables);
        eventTypes = getEventTypesFromChanges(changes);
        assertThat(eventTypes).containsExactly(DdlParserListener.EventType.ALTER_TABLE);

        Table table = tables.forTable(new TableId(PDB_NAME, "SCOTT", "TEST"));
        assertThat(table.retrieveColumnNames()).containsExactly("ID", "C1");
        assertThat(table.columnWithName("C1").typeName()).isEqualTo("NUMBER");
        assertThat(table.columnWithName("C1").length()).isEqualTo(10);
        assertThat(table.primaryKeyColumnNames()).containsExactly("ID");
    }

    @Test
    @FixFor("dbz#2405")
    public void shouldParseAlterTableAddColumnsWithMixedOutOfLineConstraints() throws Exception {
        parser.setCurrentDatabase(PDB_NAME);
        parser.setCurrentSchema("SCOTT");

        String SQL = "CREATE TABLE \"SCOTT\".\"TEST\" (C1 NUMBER(10))";

        DdlChanges changes = parser.parse(SQL, tables);
        List<DdlParserListener.EventType> eventTypes = getEventTypesFromChanges(changes);
        assertThat(eventTypes).containsExactly(DdlParserListener.EventType.CREATE_TABLE);

        changes.reset();

        SQL = "ALTER TABLE \"SCOTT\".\"TEST\" ADD (" +
                "C2 VARCHAR2(50) DEFAULT 'none' NOT NULL, " +
                "C3 NUMBER(10), " +
                "CONSTRAINT PK_TEST PRIMARY KEY (C3), " +
                "CONSTRAINT FK_C1 FOREIGN KEY (C1) REFERENCES \"SCOTT\".\"OTHER_TABLE\" (ID), " +
                "CONSTRAINT UQ_C2 UNIQUE (C2))";

        changes = parser.parse(SQL, tables);
        eventTypes = getEventTypesFromChanges(changes);
        assertThat(eventTypes).containsExactly(DdlParserListener.EventType.ALTER_TABLE);

        Table table = tables.forTable(new TableId(PDB_NAME, "SCOTT", "TEST"));
        assertThat(table.retrieveColumnNames()).containsExactly("C1", "C2", "C3");
        assertThat(table.columnWithName("C2").typeName()).isEqualTo("VARCHAR2");
        assertThat(table.columnWithName("C2").length()).isEqualTo(50);
        assertThat(table.columnWithName("C2").isOptional()).isFalse();
        assertThat(table.columnWithName("C3").typeName()).isEqualTo("NUMBER");
        assertThat(table.primaryKeyColumnNames()).containsExactly("C3");
    }

    @Test
    @FixFor("dbz#1362")
    public void shouldThrowExceptionWhenAddingVirtualColumns() throws Exception {
        parser.setCurrentDatabase(PDB_NAME);
        parser.setCurrentSchema("SCOTT");

        String SQL = "CREATE TABLE \"SCOTT\".\"TEST\" (id NUMBER(9,0) PRIMARY KEY, org_id NUMERIC(9,0), NAME varchar2(50))";

        DdlChanges changes = parser.parse(SQL, tables);
        List<DdlParserListener.EventType> eventTypes = getEventTypesFromChanges(changes);
        assertThat(eventTypes).containsExactly(DdlParserListener.EventType.CREATE_TABLE);

        Table table = tables.forTable(new TableId(PDB_NAME, "SCOTT", "TEST"));
        assertThat(table.columns()).hasSize(3);
        assertThat(table.primaryKeyColumnNames()).containsExactly("ID");

        changes.reset();

        assertThatThrownBy(() -> parser.parse("ALTER TABLE \"SCOTT\".\"TEST\" ADD (id_org_id as (org_id || '-' || id) virtual)", tables))
                .isInstanceOf(ParsingException.class)
                .hasMessageContaining("trying to add a virtual column in ORCLPDB1.SCOTT.TEST table: virtual columns are not supported.");
    }

    @Test
    @FixFor("dbz#2656")
    void shouldParseXmlTypeColumns() {
        parser.setCurrentDatabase(PDB_NAME);
        parser.setCurrentSchema("DEBEZIUM");

        parser.parse("CREATE TABLE " + TABLE_NAME + " ("
                + "ID numeric(9,0) primary key, "
                + "COL1 XMLTYPE, "
                + "COL2 \"SYS\".\"XMLTYPE\", "
                + "COL3 SYS.XMLTYPE, "
                + "COL4 \"XMLTYPE\")", tables);

        Table table = tables.forTable(new TableId(PDB_NAME, "DEBEZIUM", TABLE_NAME));
        assertThat(table.retrieveColumnNames()).containsExactly("ID", "COL1", "COL2", "COL3", "COL4");
        testColumn(table, "COL1", true, OracleTypes.SQLXML, "XMLTYPE", -1, null, true, null);
        testColumn(table, "COL2", true, OracleTypes.SQLXML, "XMLTYPE", -1, null, true, null);
        testColumn(table, "COL3", true, OracleTypes.SQLXML, "XMLTYPE", -1, null, true, null);
        testColumn(table, "COL4", true, OracleTypes.SQLXML, "XMLTYPE", -1, null, true, null);

        parser.parse("ALTER TABLE " + TABLE_NAME + " ADD (COL5 \"SYS\".\"XMLTYPE\")", tables);

        table = tables.forTable(new TableId(PDB_NAME, "DEBEZIUM", TABLE_NAME));
        testColumn(table, "COL5", true, OracleTypes.SQLXML, "XMLTYPE", -1, null, true, null);
    }

    @Test
    @FixFor("dbz#2656")
    void shouldNotResolveUnrecognizedObjectTypeColumn() {
        parser.setCurrentDatabase(PDB_NAME);
        parser.setCurrentSchema("DEBEZIUM");

        parser.parse("CREATE TABLE " + TABLE_NAME + " ("
                + "ID numeric(9,0) primary key, "
                + "COL1 \"MYSCHEMA\".\"MY_TYPE\")", tables);

        // Object types other than MDSYS.SDO_GEOMETRY and SYS.XMLTYPE are left untouched by the
        // listener, so the column keeps the ColumnEditor defaults rather than a resolved type.
        Column column = tables.forTable(new TableId(PDB_NAME, "DEBEZIUM", TABLE_NAME)).columnWithName("COL1");
        assertThat(column.jdbcType()).isEqualTo(Types.INTEGER);
        assertThat(column.typeName()).isNull();
    }

    @Test
    @FixFor("debezium/dbz#3179")
    void shouldParsePartitionValuesWithNullDateAndMixedTypeLiterals() {
        parser.setCurrentDatabase(PDB_NAME);
        parser.setCurrentSchema("DEBEZIUM");

        parser.parse("CREATE TABLE T_LIST_NULL (ID NUMBER, D DATE) "
                + "PARTITION BY LIST (ID) ("
                + "PARTITION P1 VALUES (1), "
                + "PARTITION P_NULL VALUES (NULL))", tables);

        parser.parse("CREATE TABLE T_LIST_DATE (ID NUMBER, D DATE) "
                + "PARTITION BY LIST (D) ("
                + "PARTITION P1 VALUES (DATE '2020-01-01', DATE '2020-02-01'), "
                + "PARTITION P2 VALUES (DEFAULT))", tables);

        parser.parse("CREATE TABLE T_LIST_MIXED (ID NUMBER, D DATE) "
                + "PARTITION BY LIST (ID, D) ("
                + "PARTITION P1 VALUES ((1, NULL), (2, DATE '2020-01-01')), "
                + "PARTITION P2 VALUES ((3, TIMESTAMP '2020-01-01 00:00:00')))", tables);

        parser.parse("CREATE TABLE T_RANGE_MIXED (ID NUMBER, D DATE) "
                + "PARTITION BY RANGE (ID, D) ("
                + "PARTITION P1 VALUES LESS THAN (1, TIMESTAMP '2020-01-01 00:00:00'), "
                + "PARTITION P2 VALUES LESS THAN (2, DATE '2021-01-01'), "
                + "PARTITION P3 VALUES LESS THAN (MAXVALUE, MAXVALUE))", tables);

        for (String tableName : List.of("T_LIST_NULL", "T_LIST_DATE", "T_LIST_MIXED", "T_RANGE_MIXED")) {
            final Table table = tables.forTable(new TableId(PDB_NAME, "DEBEZIUM", tableName));
            assertThat(table).as(tableName).isNotNull();
            assertThat(table.retrieveColumnNames()).as(tableName).containsExactly("ID", "D");
        }
    }

    @Test
    @FixFor("debezium/dbz#3207")
    void shouldParseCreateTableWithNestedTableObjectAttribute() {
        parser.setCurrentDatabase(PDB_NAME);
        parser.setCurrentSchema("DEBEZIUM");

        parser.parse("create table T_NESTED "
                + "(Z           NUMBER,   CISEL_ID    NUMBER,   NADR_CISEL  NUMBER,   "
                + "CISSEL_ID   NUMBER,   NADR_Z      NUMBER,   EXP_DATA KC_EXPDATA_T2)  "
                + "nested table exp_data.m_expData store as EX001305_00001_DATA ;", tables);

        parser.parse("CREATE TABLE \"T_NESTED_QUOTED\" "
                + "(\"Z\" NUMBER, \"CISEL_ID\" NUMBER, \"NADR_CISEL\" NUMBER, "
                + "\"CISSEL_ID\" NUMBER, \"NADR_Z\" NUMBER, \"EXP_DATA\" \"KC_EXPDATA_T2\") "
                + "NESTED TABLE \"EXP_DATA\".\"M_EXPDATA\" STORE AS \"EXP_DATA_NT\";", tables);

        for (String tableName : List.of("T_NESTED", "T_NESTED_QUOTED")) {
            final Table table = tables.forTable(new TableId(PDB_NAME, "DEBEZIUM", tableName));
            assertThat(table).as(tableName).isNotNull();
            assertThat(table.retrieveColumnNames()).as(tableName)
                    .containsExactly("Z", "CISEL_ID", "NADR_CISEL", "CISSEL_ID", "NADR_Z", "EXP_DATA");
        }
    }

    @Test
    @FixFor("debezium/dbz#2794")
    void shouldResolveOctetLengthFromLengthSemanticsAndCharacterSets() {
        useParserWithConverters(CharacterSet.AL32UTF8_CHARSET, CharacterSet.AL16UTF16_CHARSET, true);

        parser.parse("CREATE TABLE " + TABLE_NAME + " ("
                + "ID numeric(9,0) primary key, "
                + "C1 varchar2(2000 char), "
                + "C2 varchar2(2000 byte), "
                + "C3 varchar2(2000), "
                + "C4 nvarchar2(2000), "
                + "C5 raw(4000), "
                + "C6 varchar2(10000 char), "
                + "C7 varchar(100 char))", tables);

        final Table table = tables.forTable(new TableId(PDB_NAME, "DEBEZIUM", TABLE_NAME));
        assertOctetLength(table, "ID", Column.UNSET_INT_VALUE);
        assertOctetLength(table, "C1", 8000);
        assertOctetLength(table, "C2", 2000);
        assertOctetLength(table, "C3", 2000);
        assertOctetLength(table, "C4", 4000);
        // The byte length is only recorded for the string types that can be extended strings
        assertOctetLength(table, "C5", Column.UNSET_INT_VALUE);
        // Oracle limits the byte length to the maximum string size
        assertOctetLength(table, "C6", 32767);
        assertOctetLength(table, "C7", 400);

        // The declared length is unchanged and stays in characters
        assertThat(table.columnWithName("C1").length()).isEqualTo(2000);
    }

    @Test
    @FixFor("debezium/dbz#2794")
    void shouldResolveNationalOctetLengthFromNationalCharacterSet() {
        useParserWithConverters(CharacterSet.AL32UTF8_CHARSET, CharacterSet.UTF8_CHARSET, true);

        parser.parse("CREATE TABLE " + TABLE_NAME + " (ID numeric(9,0) primary key, C1 nvarchar2(2000))", tables);

        assertOctetLength(tables.forTable(new TableId(PDB_NAME, "DEBEZIUM", TABLE_NAME)), "C1", 6000);
    }

    @Test
    @FixFor("debezium/dbz#2794")
    void shouldResolveOctetLengthForMultibyteCharacterSetThatIsNotUnicode() {
        useParserWithConverters(CharacterSet.ZHS16GBK_CHARSET, CharacterSet.AL16UTF16_CHARSET, true);

        parser.parse("CREATE TABLE " + TABLE_NAME + " (ID numeric(9,0) primary key, C1 varchar2(3000 char), C2 varchar2(3000 byte))", tables);

        final Table table = tables.forTable(new TableId(PDB_NAME, "DEBEZIUM", TABLE_NAME));
        assertOctetLength(table, "C1", 6000);
        assertOctetLength(table, "C2", 3000);
    }

    @Test
    @FixFor("debezium/dbz#2794")
    void shouldLimitOctetLengthToStandardMaxStringSize() {
        useParserWithConverters(CharacterSet.AL32UTF8_CHARSET, CharacterSet.AL16UTF16_CHARSET, false);

        parser.parse("CREATE TABLE " + TABLE_NAME + " ("
                + "ID numeric(9,0) primary key, "
                + "C1 varchar2(2000 char), "
                + "C2 nvarchar2(2000), "
                + "C3 varchar2(500 char))", tables);

        final Table table = tables.forTable(new TableId(PDB_NAME, "DEBEZIUM", TABLE_NAME));
        assertOctetLength(table, "C1", 4000);
        assertOctetLength(table, "C2", 4000);
        assertOctetLength(table, "C3", 2000);
    }

    @Test
    @FixFor("debezium/dbz#2794")
    void shouldUpdateOctetLengthWhenColumnIsModified() {
        useParserWithConverters(CharacterSet.AL32UTF8_CHARSET, CharacterSet.AL16UTF16_CHARSET, true);
        final TableId tableId = new TableId(PDB_NAME, "DEBEZIUM", TABLE_NAME);

        parser.parse("CREATE TABLE " + TABLE_NAME + " (ID numeric(9,0) primary key, C1 varchar2(2000 char))", tables);
        final Column original = tables.forTable(tableId).columnWithName("C1");
        assertOctetLength(tables.forTable(tableId), "C1", 8000);

        parser.parse("ALTER TABLE " + TABLE_NAME + " MODIFY (C1 varchar2(2000 byte))", tables);
        final Column modified = tables.forTable(tableId).columnWithName("C1");
        assertOctetLength(tables.forTable(tableId), "C1", 2000);
        // Only the length semantics changed, but that must still be detected as a column change
        assertThat(modified.length()).isEqualTo(original.length());
        assertThat(modified).isNotEqualTo(original);

        parser.parse("ALTER TABLE " + TABLE_NAME + " MODIFY (C1 number(9,0))", tables);
        assertOctetLength(tables.forTable(tableId), "C1", Column.UNSET_INT_VALUE);
    }

    @Test
    @FixFor("debezium/dbz#2794")
    void shouldOnlyResolveOctetLengthForColumnsRedefinedByDdl() {
        // A table recorded without byte lengths, like schema history written by an earlier version
        parser.setCurrentDatabase(PDB_NAME);
        parser.setCurrentSchema("DEBEZIUM");
        parser.parse("CREATE TABLE " + TABLE_NAME + " (ID numeric(9,0) primary key, C1 varchar2(2000 char))", tables);

        useParserWithConverters(CharacterSet.AL32UTF8_CHARSET, CharacterSet.AL16UTF16_CHARSET, true);
        final TableId tableId = new TableId(PDB_NAME, "DEBEZIUM", TABLE_NAME);

        // DDL that does not redefine C1 leaves its byte length unknown
        parser.parse("ALTER TABLE " + TABLE_NAME + " ADD C2 number(9,0)", tables);
        assertOctetLength(tables.forTable(tableId), "C1", Column.UNSET_INT_VALUE);

        // Redefining the data type of C1 resolves its byte length
        parser.parse("ALTER TABLE " + TABLE_NAME + " MODIFY (C1 varchar2(2000 char))", tables);
        assertOctetLength(tables.forTable(tableId), "C1", 8000);
    }

    @Test
    @FixFor("debezium/dbz#2794")
    void shouldUseDatabaseLengthSemanticsWithoutExplicitCharOrByte() {
        useParserWithConverters(CharacterSet.AL32UTF8_CHARSET, CharacterSet.AL16UTF16_CHARSET, true, true);

        parser.parse("CREATE TABLE " + TABLE_NAME + " ("
                + "ID numeric(9,0) primary key, "
                + "C1 varchar2(2000), "
                + "C2 varchar2(2000 byte), "
                + "C3 varchar2(2000 char))", tables);

        final Table table = tables.forTable(new TableId(PDB_NAME, "DEBEZIUM", TABLE_NAME));
        // NLS_LENGTH_SEMANTICS is CHAR, so the length without CHAR or BYTE is in characters
        assertOctetLength(table, "C1", 8000);
        assertOctetLength(table, "C2", 2000);
        assertOctetLength(table, "C3", 8000);
    }

    @Test
    @FixFor("debezium/dbz#2794")
    void shouldLeaveOctetLengthUnsetWithoutValueConverters() {
        parser.setCurrentDatabase(PDB_NAME);
        parser.setCurrentSchema("DEBEZIUM");

        parser.parse("CREATE TABLE " + TABLE_NAME + " (ID numeric(9,0) primary key, C1 varchar2(2000 char), C2 raw(100))", tables);

        final Table table = tables.forTable(new TableId(PDB_NAME, "DEBEZIUM", TABLE_NAME));
        assertOctetLength(table, "C1", Column.UNSET_INT_VALUE);
        assertOctetLength(table, "C2", Column.UNSET_INT_VALUE);
    }

    private void useParserWithConverters(int databaseCharacterSet, int nationalCharacterSet, boolean extendedStrings) {
        useParserWithConverters(databaseCharacterSet, nationalCharacterSet, extendedStrings, false);
    }

    private void useParserWithConverters(int databaseCharacterSet, int nationalCharacterSet, boolean extendedStrings,
                                         boolean charLengthSemantics) {
        // The value converters only use the connection to convert timestamps, which the parser never does
        final OracleConnection connection = Mockito.mock(OracleConnection.class);
        final OracleDatabaseSettings settings = new OracleDatabaseSettings(CharacterSet.make(databaseCharacterSet),
                CharacterSet.make(nationalCharacterSet), extendedStrings, charLengthSemantics);

        final OracleConnectorConfig config = new OracleConnectorConfig(TestHelper.defaultConfig().build());
        parser = new OracleDdlParser(true, config.getAdapter().getValueConverter(config, connection, settings),
                config.getTableFilters().dataCollectionFilter());
        parser.setCurrentDatabase(PDB_NAME);
        parser.setCurrentSchema("DEBEZIUM");
    }

    private static void assertOctetLength(Table table, String columnName, int expected) {
        assertThat(table.columnWithName(columnName).unwrap(OracleColumn.class).octetLength()).as(columnName).isEqualTo(expected);
    }

    private List<DdlParserListener.EventType> getEventTypesFromChanges(DdlChanges changes) {
        List<DdlParserListener.EventType> eventTypes = new ArrayList<>();
        changes.getEventsByDatabase((String dbName, List<DdlParserListener.Event> events) -> {
            events.forEach(event -> eventTypes.add(event.type()));
        });
        return eventTypes;
    }

    private void testColumn(@NotNull Table table, @NotNull String name, boolean isOptional,
                            Integer jdbcType, String typeName, Integer length, Integer scale,
                            Boolean hasDefault, Object defaultValue) {
        Column column = table.columnWithName(name);
        assertThat(column.isOptional()).isEqualTo(isOptional);
        assertThat(column.jdbcType()).isEqualTo(jdbcType);
        assertThat(column.typeName()).isEqualTo(typeName);
        assertThat(column.length()).isEqualTo(length);
        Optional<Integer> oScale = column.scale();
        if (oScale.isPresent()) {
            assertThat(oScale.get()).isEqualTo(scale);
        }
        assertThat(column.hasDefaultValue()).isEqualTo(hasDefault);
        if (column.hasDefaultValue() && column.defaultValueExpression().isPresent()) {
            assertThat(defaultValue.equals(column.defaultValueExpression().get()));
        }
    }
}
