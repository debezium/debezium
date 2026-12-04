/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.parser;

import io.debezium.connector.oracle.OracleConnectorConfig;
import io.debezium.connector.oracle.logminer.ColumnDictionaryChange;
import io.debezium.relational.Column;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;

/**
 * Parses the redo SQL of a change to {@code SYS.COL$}, the dictionary table of the columns of every table, into
 * the change of a column's row data position, see
 * {@link io.debezium.connector.oracle.relational.OracleColumn#segmentColumnId()}.
 * <p>
 * Only the object number, the row data position and the name of a column are read; the other columns of
 * {@code SYS.COL$}, which vary between Oracle versions, are skipped.
 *
 * @author Chris Cranford
 */
public class ColumnDictionaryChangeParser extends LogMinerDmlParser {

    private static final String OBJECT_ID = "OBJ#";
    private static final String SEGMENT_COLUMN_ID = "SEGCOL#";
    private static final String NAME = "NAME";

    // The parser skips every column but these, so that it does not depend on the columns of SYS.COL$
    private static final int MAX_COLUMNS = 256;

    private static final Table COLUMN_DICTIONARY = Table.editor()
            .tableId(new TableId(null, "SYS", "COL$"))
            .addColumn(Column.editor().name(OBJECT_ID).create())
            .addColumn(Column.editor().name(SEGMENT_COLUMN_ID).create())
            .addColumn(Column.editor().name(NAME).create())
            .create();

    public ColumnDictionaryChangeParser(OracleConnectorConfig connectorConfig) {
        super(connectorConfig);
    }

    /**
     * Parses the redo SQL of a {@code SYS.COL$} change.
     *
     * @param sql the redo SQL, should not be {@code null}
     * @return the change, never {@code null}
     * @throws DmlParserException if the redo SQL cannot be parsed
     */
    public ColumnDictionaryChange parse(String sql) {
        final LogMinerDmlEntry entry = parse(sql, COLUMN_DICTIONARY);
        return switch (entry.getEventType()) {
            case INSERT -> new ColumnDictionaryChange(objectId(entry.getNewValues()), ColumnDictionaryChange.NONE,
                    segmentColumnId(entry.getNewValues()), name(entry.getNewValues()));
            case DELETE -> new ColumnDictionaryChange(objectId(entry.getOldValues()), segmentColumnId(entry.getOldValues()),
                    ColumnDictionaryChange.NONE, name(entry.getOldValues()));
            // An update names the row by its key and the changed values only, the old position only when it changes
            default -> new ColumnDictionaryChange(objectId(entry.getOldValues()), segmentColumnId(entry.getOldValues()),
                    segmentColumnId(entry.getNewValues()), name(entry.getNewValues()));
        };
    }

    @Override
    protected int getColumnIndexByName(String columnName, Table table) {
        return switch (columnName) {
            case OBJECT_ID -> 0;
            case SEGMENT_COLUMN_ID -> 1;
            case NAME -> 2;
            default -> SKIPPED_COLUMN;
        };
    }

    @Override
    protected int getMaxColumnCount(Table table) {
        return MAX_COLUMNS;
    }

    private static long objectId(Object[] values) {
        if (values[0] == null) {
            throw new DmlParserException("The change to SYS.COL$ does not name the object of the column");
        }
        return Long.parseLong((String) values[0]);
    }

    private static int segmentColumnId(Object[] values) {
        return values[1] == null ? ColumnDictionaryChange.NONE : Integer.parseInt((String) values[1]);
    }

    private static String name(Object[] values) {
        return (String) values[2];
    }
}
