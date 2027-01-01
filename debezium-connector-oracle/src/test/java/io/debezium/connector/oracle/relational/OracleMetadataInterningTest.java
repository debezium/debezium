/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.relational;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Types;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import io.debezium.doc.FixFor;
import io.debezium.relational.TableId;
import io.debezium.util.Interner;

class OracleMetadataInterningTest {

    private static final TableId TABLE_ID = new TableId("db", "s", "a");

    @AfterEach
    void resetInterner() {
        Interner.clear();
        Interner.activate(Interner.Mode.OFF);
    }

    @ParameterizedTest
    @FixFor("debezium/dbz#3358")
    @EnumSource(value = Interner.Mode.class, names = { "ON", "SHARED" })
    void columnKeepsItsName(Interner.Mode mode) {
        Interner.activate(mode);
        final OracleColumn first = column("ID");
        final OracleColumn second = column("id");
        assertThat(second.name()).isEqualTo("id");
        assertThat(second.octetLength()).isEqualTo(8);
        assertThat(second).isEqualTo(first);
        assertThat(column("ID")).isSameAs(first);
    }

    @ParameterizedTest
    @FixFor("debezium/dbz#3358")
    @EnumSource(value = Interner.Mode.class, names = { "ON", "SHARED" })
    void tableKeepsReplacementColumnName(Interner.Mode mode) {
        final OracleTable first = table("ID");
        Interner.activate(mode);
        Interner.intern(first);

        final OracleTable replacement = table("id");
        assertThat(replacement.retrieveColumnNames()).containsExactly("id");
        assertThat(replacement).isEqualTo(first);
    }

    private static OracleColumn column(String name) {
        final OracleColumnEditor editor = OracleRelationalMetadataFactory.INSTANCE.columnEditor();
        editor.name(name).type("VARCHAR2").jdbcType(Types.VARCHAR).position(1);
        return editor.octetLength(8).create();
    }

    private static OracleTable table(String name) {
        final OracleTableEditor editor = OracleRelationalMetadataFactory.INSTANCE.tableEditor();
        editor.tableId(TABLE_ID).addColumn(column(name));
        return editor.create();
    }
}
