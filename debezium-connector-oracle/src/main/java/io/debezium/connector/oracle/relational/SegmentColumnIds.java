/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.relational;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import io.debezium.relational.Column;
import io.debezium.relational.Table;

/**
 * Sets, carries over and clears the row data positions of an {@link OracleTable}, see
 * {@link OracleColumn#segmentColumnId()}.
 * <p>
 * A table either has a position for every column or none at all: whenever a position cannot be determined,
 * all of the table's positions are cleared, so that a stale position never maps a value to the wrong column.
 *
 * @author Chris Cranford
 */
public final class SegmentColumnIds {

    private SegmentColumnIds() {
    }

    /**
     * Sets the positions of a table from the positions of all of its columns in Oracle, as read from
     * {@code ALL_TAB_COLS}, where a virtual column has position {@code 0}. Positions of columns that are not part
     * of the table, such as hidden columns, become its hidden positions.
     *
     * @param table the table, should not be {@code null}
     * @param segmentColumnIdsByName the position of every column of the table in Oracle, by column name
     * @return the table with its positions set, or with none if a column of the table has no position
     */
    public static Table apply(Table table, Map<String, Integer> segmentColumnIdsByName) {
        if (!(table instanceof OracleTable)) {
            return table;
        }

        final List<Column> columns = new ArrayList<>(table.columns().size());
        for (Column column : table.columns()) {
            final Integer segmentColumnId = segmentColumnIdsByName.get(column.name());
            if (segmentColumnId == null) {
                return clear(table);
            }
            columns.add(withSegmentColumnId(column, segmentColumnId));
        }

        final Set<Integer> hiddenSegmentColumnIds = new TreeSet<>();
        segmentColumnIdsByName.forEach((name, segmentColumnId) -> {
            if (segmentColumnId > 0 && table.columnWithName(name) == null) {
                hiddenSegmentColumnIds.add(segmentColumnId);
            }
        });

        return create(table, columns, hiddenSegmentColumnIds);
    }

    /**
     * Carries the positions of a table over a schema change that was applied from its DDL alone. A column keeps
     * the position it carries, which an edited column such as a renamed or modified one keeps, or else takes the
     * position of the column with the same name before the change; the hidden positions are kept. The positions
     * are cleared when a column was added or dropped, because Oracle then assigns or renumbers positions in a
     * way the DDL does not describe.
     *
     * @param before the table before the change, may be {@code null}
     * @param after the table after the change, should not be {@code null}
     * @return the table after the change with the positions carried over, or with none
     */
    public static Table carryOver(Table before, Table after) {
        if (!(after instanceof OracleTable)) {
            return after;
        }
        if (!(before instanceof OracleTable oracleBefore) || !oracleBefore.hasSegmentColumnIds()) {
            return clear(after);
        }

        final Set<Integer> used = new TreeSet<>();
        final List<Column> columns = new ArrayList<>(after.columns().size());
        for (Column column : after.columns()) {
            int segmentColumnId = segmentColumnIdOf(column);
            if (segmentColumnId == Column.UNSET_INT_VALUE) {
                final Column previous = before.columnWithName(column.name());
                if (previous == null) {
                    // An added column has a position the DDL does not describe
                    return clear(after);
                }
                segmentColumnId = segmentColumnIdOf(previous);
            }
            used.add(segmentColumnId);
            columns.add(withSegmentColumnId(column, segmentColumnId));
        }

        for (Column column : before.columns()) {
            final int segmentColumnId = segmentColumnIdOf(column);
            if (segmentColumnId > 0 && !used.contains(segmentColumnId)) {
                // A dropped column renumbers the positions after it
                return clear(after);
            }
        }

        return create(after, columns, oracleBefore.hiddenSegmentColumnIds());
    }

    /**
     * Clears the positions of a table.
     *
     * @param table the table, should not be {@code null}
     * @return the table without positions
     */
    public static Table clear(Table table) {
        if (!hasAny(table)) {
            return table;
        }
        final List<Column> columns = new ArrayList<>(table.columns().size());
        for (Column column : table.columns()) {
            columns.add(withSegmentColumnId(column, Column.UNSET_INT_VALUE));
        }
        return create(table, columns, Set.of());
    }

    /**
     * @param table the table, should not be {@code null}
     * @return whether any column of the table, or the table itself, has a position
     */
    public static boolean hasAny(Table table) {
        if (!(table instanceof OracleTable oracleTable)) {
            return false;
        }
        if (!oracleTable.hiddenSegmentColumnIds().isEmpty()) {
            return true;
        }
        for (Column column : table.columns()) {
            if (segmentColumnIdOf(column) != Column.UNSET_INT_VALUE) {
                return true;
            }
        }
        return false;
    }

    private static int segmentColumnIdOf(Column column) {
        return column instanceof OracleColumn oracleColumn ? oracleColumn.segmentColumnId() : Column.UNSET_INT_VALUE;
    }

    private static Column withSegmentColumnId(Column column, int segmentColumnId) {
        if (!(column instanceof OracleColumn oracleColumn) || oracleColumn.segmentColumnId() == segmentColumnId) {
            return column;
        }
        return oracleColumn.edit().segmentColumnId(segmentColumnId).create();
    }

    private static Table create(Table table, List<Column> columns, Set<Integer> hiddenSegmentColumnIds) {
        final OracleTableEditor editor = ((OracleTable) table).edit();
        editor.setColumns(columns);
        editor.hiddenSegmentColumnIds(hiddenSegmentColumnIds);
        return editor.create();
    }
}
