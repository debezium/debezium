/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.parser;

import java.util.HashMap;
import java.util.Map;

import io.debezium.DebeziumException;
import io.debezium.connector.oracle.OracleConnectorConfig;
import io.debezium.connector.oracle.relational.OracleColumn;
import io.debezium.connector.oracle.relational.OracleTable;
import io.debezium.relational.Column;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;

/**
 * A specialized implementation of {@link LogMinerDmlParser} that aims to map the column names when a
 * SQL reconstruction by LogMiner fails from {@code COLx} format to the actual column name using the
 * relational table model.
 * <p>
 * This implementation is only used when detecting a SQL reconstruction failure to minimize the total
 * parser overhead to be applied only in this circumstance.
 *
 * @author Chris Cranford
 */
public class LogMinerColumnResolverDmlParser extends LogMinerDmlParser {

    private Map<TableId, Map<String, Integer>> tableColumnPositionCache = new HashMap<>();
    private final Map<TableId, SegmentColumnIndexes> segmentColumnIndexCache = new HashMap<>();

    public LogMinerColumnResolverDmlParser(OracleConnectorConfig connectorConfig) {
        super(connectorConfig);
    }

    @Override
    protected int getColumnIndexByName(String columnName, Table table) {
        if (columnName.matches("COL \\d*")) {
            if (columnName.length() > 4 && table instanceof OracleTable oracleTable) {
                final SegmentColumnIndexes indexes = getSegmentColumnIndexes(oracleTable);
                if (indexes.hasSegmentColumnIds()) {
                    return getColumnIndexBySegmentColumnId(Integer.parseInt(columnName.substring(4)), indexes);
                }
            }

            Map<String, Integer> tableColumnPositions = tableColumnPositionCache.get(table.id());
            if (tableColumnPositions == null || !tableColumnPositions.containsKey(columnName)) {
                tableColumnPositions = updateTableColumnPositionCache(table);
            }

            final Integer position = tableColumnPositions.get(columnName);
            if (position == null) {
                throw new DebeziumException("Failed to find column " + columnName + " in table column position cache");
            }

            return position;
        }
        return super.getColumnIndexByName(columnName, table);
    }

    @Override
    protected int getMaxColumnCount(Table table) {
        if (table instanceof OracleTable oracleTable && getSegmentColumnIndexes(oracleTable).hasSegmentColumnIds()) {
            return table.columns().size() + oracleTable.hiddenSegmentColumnIds().size();
        }
        return super.getMaxColumnCount(table);
    }

    /**
     * Resolves a {@code COL n} column by its row data position, which LogMiner names the column by, see
     * {@link OracleColumn#segmentColumnId()}.
     *
     * @param segmentColumnId the row data position, the {@code n} of the column name
     * @param indexes the indexes of a table that has row data positions for all of its columns
     * @return the column's index, or {@link #SKIPPED_COLUMN} when the position belongs to a hidden column
     */
    private int getColumnIndexBySegmentColumnId(int segmentColumnId, SegmentColumnIndexes indexes) {
        final OracleTable table = indexes.table();
        final Integer index = indexes.indexBySegmentColumnId().get(segmentColumnId);
        if (index != null) {
            return index;
        }

        if (table.hiddenSegmentColumnIds().contains(segmentColumnId)) {
            return SKIPPED_COLUMN;
        }

        throw new DebeziumException("Column COL " + segmentColumnId + " of table '" + table.id() + "' does not match any column "
                + "position of the table, which means the table changed in a way the connector did not see.");
    }

    /**
     * @param table the table, should not be {@code null}
     * @return the indexes of the table, computed once for each instance of the table
     */
    private SegmentColumnIndexes getSegmentColumnIndexes(OracleTable table) {
        SegmentColumnIndexes indexes = segmentColumnIndexCache.get(table.id());
        if (indexes == null || indexes.table() != table) {
            // The positions change along with the table, which is then a new instance
            indexes = SegmentColumnIndexes.of(table);
            segmentColumnIndexCache.put(table.id(), indexes);
        }
        return indexes;
    }

    /**
     * The column indexes of a table by row data position.
     *
     * @param table the table the indexes were computed for
     * @param hasSegmentColumnIds whether the table has a row data position for every column
     * @param indexBySegmentColumnId the 0-based column index by row data position, empty for a table without positions
     */
    private record SegmentColumnIndexes(OracleTable table, boolean hasSegmentColumnIds, Map<Integer, Integer> indexBySegmentColumnId) {
        static SegmentColumnIndexes of(OracleTable table) {
            if (!table.hasSegmentColumnIds()) {
                return new SegmentColumnIndexes(table, false, Map.of());
            }
            final Map<Integer, Integer> indexes = new HashMap<>();
            for (Column column : table.columns()) {
                final int segmentColumnId = ((OracleColumn) column).segmentColumnId();
                if (segmentColumnId > 0) {
                    indexes.put(segmentColumnId, column.position() - 1);
                }
            }
            return new SegmentColumnIndexes(table, true, indexes);
        }
    }

    /**
     * Removes the given table from the internal table column position cache.
     *
     * @param tableId the table identifier to remove, should not be {@code null}
     */
    public void removeTableFromCache(TableId tableId) {
        tableColumnPositionCache.remove(tableId);
        segmentColumnIndexCache.remove(tableId);
    }

    /**
     * Update the table cache position for the given table.
     *
     * @param table the relational table, should not be {@code null}
     * @return map of table column positions
     */
    private Map<String, Integer> updateTableColumnPositionCache(Table table) {
        final Map<String, Integer> tableColumnPositions = new HashMap<>();
        int generatedColumns = 0;
        for (Column column : table.columns()) {
            if (column.isGenerated()) {
                generatedColumns++;
                continue;
            }
            final String columnName = String.format("COL %d", column.position() - generatedColumns);
            tableColumnPositions.put(columnName, column.position() - 1);
        }
        tableColumnPositionCache.put(table.id(), tableColumnPositions);
        return tableColumnPositions;
    }
}
