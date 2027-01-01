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
    @FixFor("debezium/dbz#3348")
    public void shouldKeepQuotedNullTextAndParseTrailingIsNullInWhereClause() {
        final Table table = Table.editor()
                .tableId(TableId.parse("EXTTEST.EXT_NULL_TEXT"))
                .addColumn(Column.editor().name("ID").create())
                .addColumn(Column.editor().name("V").create())
                .addColumn(Column.editor().name("N").create())
                .addColumn(Column.editor().name("BIG").create())
                .addColumn(Column.editor().name("O").create())
                .addColumn(Column.editor().name("Z").create())
                .create();

        // SQL_REDO captured from an Oracle 19c LogMiner session with max_string_size set to EXTENDED.
        // V and O hold the texts NULL and null, N and Z are SQL nulls, and Z is the last predicate.
        final String redoSql = "DECLARE\n" +
                " TempLob CLOB;\n" +
                " buf_c\t VARCHAR2(32767);\n" +
                " Stmt\t CLOB;\n" +
                "BEGIN\n" +
                " DBMS_LOB.CreateTemporary(TempLob, FALSE);\n" +
                " Stmt := 'update \"EXTTEST\".\"EXT_NULL_TEXT\" set \"BIG\" = :BIG where \"ID\" = ''1'' and \"V\" = ''NULL''" +
                " and \"N\" IS NULL and \"O\" = ''null'' and \"Z\" IS NULL;';";

        final LogMinerDmlEntry entry = parser.parse(redoSql, table);

        assertThat(parser.getColumnName()).isEqualTo("BIG");
        for (Object[] values : new Object[][]{ entry.getOldValues(), entry.getNewValues() }) {
            assertThat(values[0]).isEqualTo("1");
            assertThat(values[1]).isEqualTo("NULL");
            assertThat(values[2]).isNull();
            assertThat(values[4]).isEqualTo("null");
            assertThat(values[5]).isNull();
        }
    }
}
