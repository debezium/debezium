/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.relational;

import java.util.Objects;

import io.debezium.relational.ColumnImpl;

/**
 * The {@link OracleColumn} implementation.
 *
 * @author Chris Cranford
 */
final class OracleColumnImpl extends ColumnImpl implements OracleColumn {

    private final int octetLength;
    private final int segmentColumnId;

    OracleColumnImpl(OracleColumnEditor editor) {
        super(editor);
        this.octetLength = editor.octetLength();
        this.segmentColumnId = editor.segmentColumnId();
    }

    @Override
    public int octetLength() {
        return octetLength;
    }

    @Override
    public int segmentColumnId() {
        return segmentColumnId;
    }

    @Override
    public OracleColumnEditor edit() {
        return copyTo(new OracleColumnEditorImpl()).octetLength(octetLength).segmentColumnId(segmentColumnId);
    }

    @Override
    public boolean equals(Object obj) {
        return obj instanceof OracleColumn that && super.equals(that) && octetLength == that.octetLength()
                && segmentColumnId == that.segmentColumnId();
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), octetLength, segmentColumnId);
    }

    @Override
    protected void appendExtensions(StringBuilder sb) {
        if (octetLength != UNSET_INT_VALUE) {
            sb.append(" OCTET_LENGTH ").append(octetLength);
        }
        if (segmentColumnId != UNSET_INT_VALUE) {
            sb.append(" SEGMENT_COLUMN_ID ").append(segmentColumnId);
        }
    }
}
