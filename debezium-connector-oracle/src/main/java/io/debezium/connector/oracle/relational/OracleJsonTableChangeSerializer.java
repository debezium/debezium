/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.relational;

import java.util.Set;
import java.util.TreeSet;

import io.debezium.document.Array;
import io.debezium.document.Document;
import io.debezium.relational.Column;
import io.debezium.relational.ColumnEditor;
import io.debezium.relational.RelationalMetadataFactory;
import io.debezium.relational.Table;
import io.debezium.relational.TableEditor;
import io.debezium.relational.history.JsonTableChangeSerializer;

/**
 * Writes and reads the Oracle-specific table and column metadata in schema history, nested under an
 * {@code oracle} entry of the table document and of each column document. Documents written before that
 * entry existed are read with the metadata left unset.
 *
 * @author Chris Cranford
 */
public class OracleJsonTableChangeSerializer extends JsonTableChangeSerializer {

    static final String ORACLE_KEY = "oracle";
    static final String OCTET_LENGTH_KEY = "octetLength";
    static final String SEGMENT_COLUMN_ID_KEY = "segmentColumnId";
    static final String HIDDEN_SEGMENT_COLUMN_IDS_KEY = "hiddenSegmentColumnIds";

    public OracleJsonTableChangeSerializer(RelationalMetadataFactory metadataFactory) {
        super(metadataFactory);
    }

    @Override
    protected void writeColumnExtensions(Column column, Document document) {
        if (column instanceof OracleColumn oracleColumn) {
            if (oracleColumn.octetLength() != Column.UNSET_INT_VALUE) {
                oracleDocument(document).setNumber(OCTET_LENGTH_KEY, oracleColumn.octetLength());
            }
            if (oracleColumn.segmentColumnId() != Column.UNSET_INT_VALUE) {
                oracleDocument(document).setNumber(SEGMENT_COLUMN_ID_KEY, oracleColumn.segmentColumnId());
            }
        }
    }

    @Override
    protected void readColumnExtensions(Document document, ColumnEditor editor) {
        final Document oracle = document.getDocument(ORACLE_KEY);
        if (oracle != null && editor instanceof OracleColumnEditor oracleEditor) {
            final Integer octetLength = oracle.getInteger(OCTET_LENGTH_KEY);
            if (octetLength != null) {
                oracleEditor.octetLength(octetLength);
            }
            final Integer segmentColumnId = oracle.getInteger(SEGMENT_COLUMN_ID_KEY);
            if (segmentColumnId != null) {
                oracleEditor.segmentColumnId(segmentColumnId);
            }
        }
    }

    @Override
    protected void writeTableExtensions(Table table, Document document) {
        if (table instanceof OracleTable oracleTable && !oracleTable.hiddenSegmentColumnIds().isEmpty()) {
            final Array ids = Array.create();
            oracleTable.hiddenSegmentColumnIds().forEach(ids::add);
            oracleDocument(document).setArray(HIDDEN_SEGMENT_COLUMN_IDS_KEY, ids);
        }
    }

    @Override
    protected void readTableExtensions(Document document, TableEditor editor) {
        final Document oracle = document.getDocument(ORACLE_KEY);
        if (oracle != null && editor instanceof OracleTableEditor oracleEditor) {
            final Array ids = oracle.getArray(HIDDEN_SEGMENT_COLUMN_IDS_KEY);
            if (ids != null) {
                final Set<Integer> hiddenSegmentColumnIds = new TreeSet<>();
                ids.forEach(entry -> hiddenSegmentColumnIds.add(entry.getValue().asInteger()));
                oracleEditor.hiddenSegmentColumnIds(hiddenSegmentColumnIds);
            }
        }
    }

    private static Document oracleDocument(Document document) {
        final Document oracle = document.getDocument(ORACLE_KEY);
        return oracle != null ? oracle : document.setDocument(ORACLE_KEY);
    }
}
