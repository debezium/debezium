/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.relational;

import java.util.Set;

import io.debezium.common.annotation.Incubating;
import io.debezium.relational.Column;
import io.debezium.relational.Table;

/**
 * A {@link Table} of an Oracle database, the type of every table the Oracle connector creates through
 * {@link OracleRelationalMetadataFactory}. Oracle-specific table metadata is added here.
 *
 * @author Chris Cranford
 */
@Incubating
public interface OracleTable extends Table {

    /**
     * Get the positions in the row data, see {@link OracleColumn#segmentColumnId()}, that are taken by columns
     * that are not among {@link #columns()}, such as the hidden column Oracle adds for a column added with a
     * default value, or a column set unused. LogMiner reports their values like those of any other column.
     *
     * @return the positions, never {@code null}; only meaningful when {@link #hasSegmentColumnIds()} is true
     */
    Set<Integer> hiddenSegmentColumnIds();

    /**
     * Get whether the row data positions of the table are known, which is only the case when every column has
     * one. A table whose columns are known only in part is treated as not having any.
     *
     * @return true if every column has a row data position, false otherwise
     */
    default boolean hasSegmentColumnIds() {
        if (columns().isEmpty()) {
            return false;
        }

        for (Column column : columns()) {
            if (!(column instanceof OracleColumn oracleColumn) || oracleColumn.segmentColumnId() == Column.UNSET_INT_VALUE) {
                return false;
            }
        }
        return true;
    }

    @Override
    OracleTableEditor edit();
}
