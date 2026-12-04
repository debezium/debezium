/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.relational;

import java.util.Collections;
import java.util.Set;
import java.util.SortedSet;
import java.util.TreeSet;

import io.debezium.relational.TableEditorImpl;
import io.debezium.util.Interner;

/**
 * The {@link OracleTableEditor} implementation.
 *
 * @author Chris Cranford
 */
final class OracleTableEditorImpl extends TableEditorImpl implements OracleTableEditor {

    private SortedSet<Integer> hiddenSegmentColumnIds = Collections.emptySortedSet();

    @Override
    public Set<Integer> hiddenSegmentColumnIds() {
        return hiddenSegmentColumnIds;
    }

    @Override
    public OracleTableEditor hiddenSegmentColumnIds(Set<Integer> hiddenSegmentColumnIds) {
        this.hiddenSegmentColumnIds = hiddenSegmentColumnIds == null || hiddenSegmentColumnIds.isEmpty()
                ? Collections.emptySortedSet()
                : Collections.unmodifiableSortedSet(new TreeSet<>(hiddenSegmentColumnIds));
        return this;
    }

    @Override
    public OracleTable create() {
        checkCreatable();
        return Interner.intern(new OracleTableImpl(this));
    }
}
