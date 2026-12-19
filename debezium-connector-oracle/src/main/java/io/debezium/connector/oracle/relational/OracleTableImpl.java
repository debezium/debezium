/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.relational;

import java.util.Objects;
import java.util.Set;

import io.debezium.relational.TableImpl;

/**
 * The {@link OracleTable} implementation.
 *
 * @author Chris Cranford
 */
final class OracleTableImpl extends TableImpl implements OracleTable {

    private final Set<Integer> hiddenSegmentColumnIds;

    OracleTableImpl(OracleTableEditor editor) {
        super(editor);
        this.hiddenSegmentColumnIds = editor.hiddenSegmentColumnIds();
    }

    @Override
    public Set<Integer> hiddenSegmentColumnIds() {
        return hiddenSegmentColumnIds;
    }

    @Override
    public OracleTableEditor edit() {
        return copyTo(new OracleTableEditorImpl()).hiddenSegmentColumnIds(hiddenSegmentColumnIds);
    }

    @Override
    public boolean equals(Object obj) {
        return obj instanceof OracleTable that && super.equals(obj) && hiddenSegmentColumnIds.equals(that.hiddenSegmentColumnIds());
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), hiddenSegmentColumnIds);
    }

    @Override
    protected void appendExtensions(StringBuilder sb, String prefix) {
        if (!hiddenSegmentColumnIds.isEmpty()) {
            sb.append(prefix).append("hidden segment column ids: ").append(hiddenSegmentColumnIds).append(System.lineSeparator());
        }
    }
}
