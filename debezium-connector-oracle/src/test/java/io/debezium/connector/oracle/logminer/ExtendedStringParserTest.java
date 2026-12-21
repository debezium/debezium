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

    // ---- quote layers ----
    // Real 32K_BEGIN text (captured from LogMiner, MAX_STRING_SIZE=EXTENDED): the UPDATE is a PL/SQL string literal and every
    // quote is doubled once at that level; the statement is unwrapped as a whole, so a value must not be unescaped again.

    private static final String DATA_COMPLEX = "2\"'\" sd f\"\"\" '''' ''"; // DBZ-4994, data form

    private Table quotesTable() {
        return Table.editor()
                .tableId(TableId.parse("DEBEZIUM.TEST_TABLE"))
                .addColumn(Column.editor().name("ID").create())
                .addColumn(Column.editor().name("VAL").create())
                .addColumn(Column.editor().name("DATA").create())
                .create();
    }

    private LogMinerDmlEntry parse32kUpdate(String update) {
        final String redoSql = "DECLARE\n" +
                " TempLob CLOB;\n" +
                " buf_c   VARCHAR2(32767);\n" +
                " Stmt    CLOB;\n" +
                "BEGIN\n" +
                " DBMS_LOB.CreateTemporary(TempLob, FALSE);\n" +
                " Stmt := '" + update.replace("'", "''") + "';";
        return parser.parse(redoSql, quotesTable());
    }

    private LogMinerDmlEntry parse32k(String data) {
        // the UPDATE text carries the stored value as is
        return parse32kUpdate("update \"DEBEZIUM\".\"TEST_TABLE\" a set a.\"DATA\" = :DATA where a.\"ID\" = '1' and a.\"VAL\" = '"
                + data + "';");
    }

    private void assertValue(String data) {
        final LogMinerDmlEntry entry = parse32k(data);
        assertThat(entry.getOldValues()[0]).isEqualTo("1");
        assertThat(entry.getOldValues()[1]).isEqualTo(data);
        assertThat(entry.getNewValues()[1]).isEqualTo(data);
    }

    @Test
    @FixFor("debezium/dbz#3347")
    public void shouldParseAdjacentApostrophesInExtendedStringWhereValue() {
        // stored a''b: real SQL_REDO has ''a''''b''
        assertValue("a''b");
    }

}
