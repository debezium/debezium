/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

import io.debezium.connector.oracle.junit.SkipWhenAdapterNameIsNot;
import io.debezium.connector.oracle.logminer.parser.ExtendedStringParser;
import io.debezium.connector.oracle.logminer.parser.LogMinerDmlEntry;
import io.debezium.doc.FixFor;
import io.debezium.relational.Column;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;

/**
 * @author Sergei Nikolaev
 */
@SkipWhenAdapterNameIsNot(value = SkipWhenAdapterNameIsNot.AdapterName.ANY_LOGMINER)
public class ExtendedStringParserTest {

    private static final ExtendedStringParser parser = new ExtendedStringParser();

    @Test
    @FixFor({ "debezium/dbz#2366", "debezium/dbz#2671" })
    public void shouldParseExtendedStringBeginRedoSqlWithTableAlias() {
        final Table table = Table.editor()
                .tableId(TableId.parse("DEBEZIUM.TEST_TABLE"))
                .addColumn(Column.editor().name("ID").create())
                .addColumn(Column.editor().name("DATA").create())
                .create();

        final String redoSql = "DECLARE\n" +
                " TempLob CLOB;\n" +
                " buf_c   VARCHAR2(32767);\n" +
                " Stmt    CLOB;\n" +
                "BEGIN\n" +
                " DBMS_LOB.CreateTemporary(TempLob, FALSE);\n" +
                " Stmt := 'update \"DEBEZIUM\".\"TEST_TABLE\" a set a.\"DATA\" = :DATA where a.\"ID\" = ''1'';';";

        final LogMinerDmlEntry entry = parser.parse(redoSql, table);

        assertThat(parser.getColumnName()).isEqualTo("DATA");
        assertThat(entry.getNewValues()[0]).isEqualTo("1");
        assertThat(entry.getOldValues()[0]).isEqualTo("1");
        assertThat(parser.getSchemaName()).isEqualTo("DEBEZIUM");
        assertThat(parser.getTableName()).isEqualTo("TEST_TABLE");
        assertThat(entry.getObjectOwner()).isEqualTo("DEBEZIUM");
        assertThat(entry.getObjectName()).isEqualTo("TEST_TABLE");
    }

    @Test
    @FixFor({ "debezium/dbz#2366", "debezium/dbz#2671" })
    public void shouldParseExtendedStringBeginRedoSqlWithoutTableAlias() {
        final Table table = Table.editor()
                .tableId(TableId.parse("DEBEZIUM.TEST_TABLE"))
                .addColumn(Column.editor().name("ID").create())
                .addColumn(Column.editor().name("DATA").create())
                .create();

        final String redoSql = "DECLARE\n" +
                " TempLob CLOB;\n" +
                " buf_c   VARCHAR2(32767);\n" +
                " Stmt    CLOB;\n" +
                "BEGIN\n" +
                " DBMS_LOB.CreateTemporary(TempLob, FALSE);\n" +
                " Stmt := 'update \"DEBEZIUM\".\"TEST_TABLE\" set \"DATA\" = :DATA where \"ID\" = ''1'';';";

        final LogMinerDmlEntry entry = parser.parse(redoSql, table);

        assertThat(parser.getColumnName()).isEqualTo("DATA");
        assertThat(entry.getNewValues()[0]).isEqualTo("1");
        assertThat(entry.getOldValues()[0]).isEqualTo("1");
        assertThat(parser.getSchemaName()).isEqualTo("DEBEZIUM");
        assertThat(parser.getTableName()).isEqualTo("TEST_TABLE");
        assertThat(entry.getObjectOwner()).isEqualTo("DEBEZIUM");
        assertThat(entry.getObjectName()).isEqualTo("TEST_TABLE");
    }

    @Test
    @FixFor("debezium/dbz#3347")
    public void shouldParseAdjacentApostrophesInExtendedStringWhereValue() {
        final Table table = Table.editor()
                .tableId(TableId.parse("DEBEZIUM.TEST_TABLE"))
                .addColumn(Column.editor().name("ID").create())
                .addColumn(Column.editor().name("VAL").create())
                .addColumn(Column.editor().name("DATA").create())
                .create();

        // Matches the shape LogMiner writes with MAX_STRING_SIZE=EXTENDED: the UPDATE is a PL/SQL string literal, so every
        // quote is doubled once and the stored value a''b is written as ''a''''b''. The statement is unescaped as a whole,
        // so the where-clause value must not be unescaped again.
        final String redoSql = "DECLARE\n" +
                " TempLob CLOB;\n" +
                " buf_c   VARCHAR2(32767);\n" +
                " Stmt    CLOB;\n" +
                "BEGIN\n" +
                " DBMS_LOB.CreateTemporary(TempLob, FALSE);\n" +
                " Stmt := 'update \"DEBEZIUM\".\"TEST_TABLE\" a set a.\"DATA\" = :DATA where a.\"ID\" = ''1'' and a.\"VAL\" = ''a''''b'';';";

        final LogMinerDmlEntry entry = parser.parse(redoSql, table);

        assertThat(entry.getOldValues()[0]).isEqualTo("1");
        assertThat(entry.getOldValues()[1]).isEqualTo("a''b");
        assertThat(entry.getNewValues()[1]).isEqualTo("a''b");
    }

    @Test
    @FixFor("debezium/dbz#3355")
    public void shouldParseTrailingIsNullInExtendedStringWhereClause() {
        final Table table = Table.editor()
                .tableId(TableId.parse("DEBEZIUM.TEST_TABLE"))
                .addColumn(Column.editor().name("ID").create())
                .addColumn(Column.editor().name("DATA").create())
                .addColumn(Column.editor().name("LAST_COL").optional(true).create())
                .create();

        final String redoSql = "DECLARE\n" +
                " TempLob CLOB;\n" +
                " buf_c   VARCHAR2(32767);\n" +
                " Stmt    CLOB;\n" +
                "BEGIN\n" +
                " DBMS_LOB.CreateTemporary(TempLob, FALSE);\n" +
                " Stmt := 'update \"DEBEZIUM\".\"TEST_TABLE\" set \"DATA\" = :DATA where \"ID\" = ''1'' and \"LAST_COL\" IS NULL;';";

        final LogMinerDmlEntry entry = parser.parse(redoSql, table);

        assertThat(parser.getColumnName()).isEqualTo("DATA");
        assertThat(entry.getOldValues()[0]).isEqualTo("1");
        assertThat(entry.getNewValues()[0]).isEqualTo("1");
        assertThat(entry.getOldValues()[2]).isNull();
        assertThat(entry.getNewValues()[2]).isNull();
    }

    @Test
    @FixFor("debezium/dbz#3355")
    public void shouldParseTrailingQuotedValueWithSemicolonAndFunctionCallInExtendedStringWhereClause() {
        final Table table = Table.editor()
                .tableId(TableId.parse("DEBEZIUM.TEST_TABLE"))
                .addColumn(Column.editor().name("ID").create())
                .addColumn(Column.editor().name("DATA").create())
                .addColumn(Column.editor().name("VAL").optional(true).create())
                .addColumn(Column.editor().name("DT").optional(true).create())
                .create();

        final String redoSqlWithQuotedSemicolon = "DECLARE\n" +
                " TempLob CLOB;\n" +
                " buf_c   VARCHAR2(32767);\n" +
                " Stmt    CLOB;\n" +
                "BEGIN\n" +
                " DBMS_LOB.CreateTemporary(TempLob, FALSE);\n" +
                " Stmt := 'update \"DEBEZIUM\".\"TEST_TABLE\" set \"DATA\" = :DATA where \"ID\" = ''1'' and \"VAL\" = ''a;b'';';";

        final LogMinerDmlEntry entryWithQuotedSemicolon = parser.parse(redoSqlWithQuotedSemicolon, table);
        assertThat(entryWithQuotedSemicolon.getOldValues()[2]).isEqualTo("a;b");
        assertThat(entryWithQuotedSemicolon.getNewValues()[2]).isEqualTo("a;b");

        final String redoSqlWithFunctionCall = "DECLARE\n" +
                " TempLob CLOB;\n" +
                " buf_c   VARCHAR2(32767);\n" +
                " Stmt    CLOB;\n" +
                "BEGIN\n" +
                " DBMS_LOB.CreateTemporary(TempLob, FALSE);\n" +
                " Stmt := 'update \"DEBEZIUM\".\"TEST_TABLE\" set \"DATA\" = :DATA where \"ID\" = ''1'' and \"DT\" = TO_DATE(''21/12/26'', ''DD/MM/RR'');';";

        final LogMinerDmlEntry entryWithFunctionCall = parser.parse(redoSqlWithFunctionCall, table);
        assertThat(entryWithFunctionCall.getOldValues()[3]).isEqualTo("TO_DATE('21/12/26', 'DD/MM/RR')");
        assertThat(entryWithFunctionCall.getNewValues()[3]).isEqualTo("TO_DATE('21/12/26', 'DD/MM/RR')");
    }
}
