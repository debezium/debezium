/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.postgresql;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

import io.debezium.doc.FixFor;
import io.debezium.relational.Column;
import io.debezium.relational.Table;
import io.debezium.relational.TableEditor;
import io.debezium.relational.TableId;

/**
 * Unit tests for {@link PostgresChangeRecordEmitter}.
 */
public class PostgresChangeRecordEmitterTest {

    private static final Table TABLE = table("a", "b", "c", "d");

    @Test
    @FixFor("debezium/dbz#3416")
    public void shouldResolveColumnsArrivingInTableOrder() {
        assertThat(positions(TABLE, 4, "a", "b", "c", "d")).containsExactly(0, 1, 2, 3);
    }

    @Test
    @FixFor("debezium/dbz#3416")
    public void shouldResolveColumnsFollowingMissingColumn() {
        assertThat(positions(TABLE, 4, "a", "c", "d")).containsExactly(0, 2, 3);
    }

    @Test
    @FixFor("debezium/dbz#3416")
    public void shouldResolveColumnsArrivingOutOfTableOrder() {
        assertThat(positions(TABLE, 4, "d", "b", "a", "c")).containsExactly(3, 1, 0, 2);
    }

    @Test
    @FixFor("debezium/dbz#3416")
    public void shouldResolveColumnNameDifferingOnlyByCase() {
        assertThat(positions(table("id", "name"), 2, "ID", "NAME")).containsExactly(0, 1);
    }

    @Test
    @FixFor("debezium/dbz#3416")
    public void shouldOmitUnknownColumnAndResolveFollowingColumn() {
        assertThat(positions(TABLE, 4, "a", "x", "b")).containsExactly(0, -1, 1);
    }

    @Test
    @FixFor("debezium/dbz#3416")
    public void shouldOmitColumnOutsideOfValues() {
        assertThat(positions(TABLE, 2, "a", "b", "c", "d")).containsExactly(0, 1, -1, -1);
    }

    private static int[] positions(Table table, int valuesLength, String... columnNames) {
        final Object[] values = new Object[valuesLength];
        final int[] positions = new int[columnNames.length];
        int expectedPosition = 0;
        for (int i = 0; i < columnNames.length; i++) {
            positions[i] = PostgresChangeRecordEmitter.getPosition(columnNames[i], table, expectedPosition, values);
            if (positions[i] != -1) {
                expectedPosition = positions[i] + 1;
            }
        }
        return positions;
    }

    private static Table table(String... columnNames) {
        final TableEditor editor = Table.editor().tableId(new TableId(null, "public", "t"));
        for (String columnName : columnNames) {
            editor.addColumn(Column.editor().name(columnName).create());
        }
        return editor.create();
    }
}
