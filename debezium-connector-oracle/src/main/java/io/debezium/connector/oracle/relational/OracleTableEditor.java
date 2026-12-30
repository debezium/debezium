/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.relational;

import java.util.Set;

import io.debezium.common.annotation.Incubating;
import io.debezium.relational.TableEditor;

/**
 * An editor for {@link OracleTable} instances.
 *
 * @author Chris Cranford
 */
@Incubating
public interface OracleTableEditor extends TableEditor {

    /**
     * Get the row data positions taken by columns that are not part of the table's columns.
     *
     * @return the positions, never {@code null}
     */
    Set<Integer> hiddenSegmentColumnIds();

    /**
     * Set the row data positions taken by columns that are not part of the table's columns, see
     * {@link OracleTable#hiddenSegmentColumnIds()}.
     *
     * @param hiddenSegmentColumnIds the positions, may be {@code null} or empty when there are none
     * @return this editor so methods can be chained together; never null
     */
    OracleTableEditor hiddenSegmentColumnIds(Set<Integer> hiddenSegmentColumnIds);

    @Override
    OracleTable create();
}
