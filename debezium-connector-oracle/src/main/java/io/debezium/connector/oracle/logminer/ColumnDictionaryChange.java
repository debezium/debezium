/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer;

/**
 * A change to the row data position of a column, as recorded by a change to {@code SYS.COL$}, see
 * {@link io.debezium.connector.oracle.relational.OracleColumn#segmentColumnId()}. A column that is added has no
 * previous position, a column that is removed has no position, and a column that is renumbered has both.
 *
 * @param objectId the object number of the column's table
 * @param previousSegmentColumnId the position before the change, {@link #NONE} if not known or for an added column
 * @param segmentColumnId the position after the change, {@link #NONE} if not known or for a removed column
 * @param name the column name, {@code null} if the change does not name the column
 *
 * @author Chris Cranford
 */
public record ColumnDictionaryChange(long objectId, int previousSegmentColumnId, int segmentColumnId, String name) {

    /**
     * No position, which is different from {@code 0}, the position of a virtual column.
     */
    public static final int NONE = -1;

    /**
     * @return whether the change adds, removes or renumbers a position in the row data, which a virtual column has
     *         none of
     */
    public boolean changesSegmentColumnIds() {
        return previousSegmentColumnId != segmentColumnId && (previousSegmentColumnId > 0 || segmentColumnId > 0);
    }
}
