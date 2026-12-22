/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.buffered;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

import io.debezium.doc.FixFor;
import io.debezium.relational.Column;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;

/**
 * Unit tests for {@link UnsupportedRowTables}.
 */
public class UnsupportedRowTablesTest {

    private static final TableId TABLE_ID = new TableId("PDB", "DEBEZIUM", "T");

    private static Table table(String... typeNames) {
        final var editor = Table.editor().tableId(TABLE_ID);
        int i = 0;
        for (String typeName : typeNames) {
            editor.addColumn(Column.editor().name("C" + (i++)).type(typeName).create());
        }
        return editor.create();
    }

    @Test
    @FixFor("debezium/dbz#3359")
    public void shouldStoreRowsOfTableOfScalarAndLobTypes() {
        assertThat(UnsupportedRowTables.isStored(table("NUMBER", "VARCHAR2", "NVARCHAR2", "CHAR", "DATE", "TIMESTAMP(6)", "RAW", "CLOB", "NCLOB", "BLOB", "FLOAT",
                "BINARY_DOUBLE", "TIMESTAMP(6) WITH TIME ZONE", "TIMESTAMP(6) WITH LOCAL TIME ZONE", "INTERVAL DAY(2) TO SECOND(6)", "INTERVAL YEAR(2) TO MONTH")))
                .isTrue();
    }

    @Test
    @FixFor("debezium/dbz#3359")
    public void shouldNotStoreRowsOfTableWithColumnOfOtherType() {
        for (String type : new String[]{ "XMLTYPE", "SYS.XMLTYPE", "BFILE", "LONG", "LONG RAW", "SDO_GEOMETRY", "MDSYS.SDO_GEOMETRY", "SYS.ANYDATA", "JSON", "BOOLEAN",
                "VECTOR", "RBPT", "RBVT", "RBNT", "XDB.XMLTYPE" }) {
            assertThat(UnsupportedRowTables.isStored(table("NUMBER", type))).as(type).isFalse();
        }
    }

    @Test
    @FixFor("debezium/dbz#3359")
    public void shouldNotStoreRowsOfUnknownTable() {
        assertThat(UnsupportedRowTables.isStored((Table) null)).isFalse();
        assertThat(UnsupportedRowTables.isStored(table())).isFalse();
        assertThat(UnsupportedRowTables.isStored((String) null)).isFalse();
    }
}
