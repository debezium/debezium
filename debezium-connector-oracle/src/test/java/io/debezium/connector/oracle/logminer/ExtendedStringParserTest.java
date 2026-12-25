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
    @FixFor("debezium/dbz#3378")
    public void shouldParseSingleApostropheInWhereClauseValueFollowedByAnotherColumn() {
        final LogMinerDmlEntry entry = parser.parse(redoSql("SCRATCH_MID",
                "where \"ID\" = ''1'' and \"NAME\" = ''n''3'' and \"O\" = ''0''"), table("ID", "NAME", "O", "DATA"));

        assertThat(parser.getColumnName()).isEqualTo("DATA");
        assertThat(entry.getOldValues()).containsExactly("1", "n'3", "0", null);
        assertThat(entry.getNewValues()).containsExactly("1", "n'3", "0", null);
    }

    @Test
    @FixFor("debezium/dbz#3378")
    public void shouldParseSingleApostropheInWhereClauseValueOfLastColumn() {
        final LogMinerDmlEntry entry = parser.parse(redoSql("SCRATCH_LAST",
                "where \"ID\" = ''1'' and \"NAME\" = ''a''b''"), table("ID", "DATA", "NAME"));

        assertThat(parser.getColumnName()).isEqualTo("DATA");
        assertThat(entry.getOldValues()).containsExactly("1", null, "a'b");
        assertThat(entry.getNewValues()).containsExactly("1", null, "a'b");
    }

    @Test
    @FixFor("debezium/dbz#3378")
    public void shouldParseApostrophesAtValueBoundariesInWhereClause() {
        final Table table = table("ID", "A", "B", "C", "D", "DATA");
        final LogMinerDmlEntry entry = parser.parse(redoSql("TEST_TABLE",
                "where \"ID\" = ''1'' and \"A\" = ''x'''' and \"B\" = ''''y'' and \"C\" = ''a''''b'' and \"D\" = ''''''"), table);

        assertThat(entry.getOldValues()).containsExactly("1", "x'", "'y", "a''b", "'", null);
    }

    @Test
    @FixFor("debezium/dbz#3378")
    public void shouldParseApostropheFollowedByConditionKeywordInWhereClauseValue() {
        final LogMinerDmlEntry entry = parser.parse(redoSql("TEST_TABLE",
                "where a.\"ID\" = ''1'' and a.\"NAME\" = ''it'' and more'' and a.\"O\" = ''x'' or y''"), table("ID", "NAME", "O", "DATA"));

        assertThat(entry.getOldValues()).containsExactly("1", "it' and more", "x' or y", null);
    }

    private static Table table(String... columnNames) {
        final var editor = Table.editor().tableId(TableId.parse("DEBEZIUM.TEST_TABLE"));
        for (String columnName : columnNames) {
            editor.addColumn(Column.editor().name(columnName).create());
        }
        return editor.create();
    }

    private static String redoSql(String tableName, String whereClause) {
        return "DECLARE \n" +
                " TempLob CLOB; \n" +
                " buf_c   VARCHAR2(32767); \n" +
                " Stmt    CLOB; \n" +
                "BEGIN \n" +
                " DBMS_LOB.CreateTemporary(TempLob, FALSE);\n" +
                " Stmt := 'update \"DEBEZIUM\".\"" + tableName + "\" set \"DATA\" = :DATA " + whereClause + ";'; \n";
    }
}
