/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.relational;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Types;
import java.util.Collections;
import java.util.Map;
import java.util.TreeMap;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import io.debezium.doc.FixFor;
import io.debezium.util.Interner;

class RelationalMetadataInterningTest {

    private static final TableId TABLE_ID = new TableId("db", "s", "a");

    @AfterEach
    public void reset() {
        Interner.clear();
        Interner.activate(Interner.Mode.OFF);
    }

    @ParameterizedTest
    @FixFor("debezium/dbz#3358")
    @EnumSource(value = Interner.Mode.class, names = { "ON", "SHARED" })
    public void columnKeepsItsName(Interner.Mode mode) {
        Interner.activate(mode);
        Column first = column("ID");
        Column second = column("id");
        assertThat(first.name()).isEqualTo("ID");
        assertThat(second.name()).isEqualTo("id");
        assertThat(second).isEqualTo(first);
        assertThat(column("ID")).isSameAs(first);
    }

    @ParameterizedTest
    @FixFor("debezium/dbz#3358")
    @EnumSource(value = Interner.Mode.class, names = { "ON", "SHARED" })
    public void tableKeepsItsColumnName(Interner.Mode mode) {
        final Table first = table(TABLE_ID, "ID");
        Interner.activate(mode);
        Interner.intern(first.columns());

        final Table second = table(new TableId("db", "s", "b"), "id");
        assertThat(first.retrieveColumnNames()).containsExactly("ID");
        assertThat(second.retrieveColumnNames()).containsExactly("id");
    }

    @ParameterizedTest
    @FixFor("debezium/dbz#3358")
    @EnumSource(value = Interner.Mode.class, names = { "ON", "SHARED" })
    void lookupKeepsColumnNames(Interner.Mode mode) {
        final Table first = table(TABLE_ID, "A", "b");
        final Map<String, Column> lookup = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        first.columns().forEach(column -> lookup.put(column.name(), column));

        Interner.activate(mode);
        // These spellings give the two lookup maps equal hashes without seeding the column or list pool.
        final Map<String, Column> pooled = Interner.intern(Collections.unmodifiableMap(lookup));
        final Table second = table(new TableId("db", "s", "b"), "a", "B");
        assertThat(second.retrieveColumnNames()).containsExactly("a", "B");
        assertThat(second.columnWithName("A").name()).isEqualTo("a");
        assertThat(second.columnWithName("b").name()).isEqualTo("B");
        assertThat(pooled.get("a").name()).isEqualTo("A");
    }

    @ParameterizedTest
    @FixFor("debezium/dbz#3358")
    @EnumSource(value = Interner.Mode.class, names = { "ON", "SHARED" })
    void tableEditorAndRegistryKeepReplacementColumnName(Interner.Mode mode) {
        final Table first = table(TABLE_ID, "ID");
        final Table replacement = table(TABLE_ID, "id");

        Interner.activate(mode);
        Interner.intern(first);
        assertThat(table(TABLE_ID, "id").retrieveColumnNames()).containsExactly("id");

        final Tables overwritten = new Tables();
        overwritten.overwriteTable(replacement);
        assertThat(overwritten.forTable(TABLE_ID)).isSameAs(replacement);

        final Tables updated = new Tables();
        updated.updateTable(TABLE_ID, ignored -> replacement);
        assertThat(updated.forTable(TABLE_ID)).isSameAs(replacement);
        assertThat(first).isEqualTo(replacement);
    }

    private static Column column(String name) {
        return Column.editor().name(name).type("INT").jdbcType(Types.INTEGER).position(1).create();
    }

    private static Table table(TableId id, String... names) {
        final TableEditor editor = Table.editor().tableId(id);
        for (String name : names) {
            editor.addColumn(column(name));
        }
        return editor.create();
    }
}
