/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.buffered;

import java.util.Locale;
import java.util.Set;

import io.debezium.relational.Column;
import io.debezium.relational.Table;

/**
 * Decides whether the {@code UNSUPPORTED} rows of a table are stored in the transaction buffer to resolve the changes
 * they undo.
 * <p>
 * LogMiner returns an {@code UNSUPPORTED} row with the undo flag for a change to a row piece that is not the head piece
 * of a chained row, and it also does so for a change of a column of a data type it does not support. For the latter the
 * row says nothing about which change it undoes, so the rows are only stored for a table whose columns all have a data
 * type from a fixed list: the scalar types and the {@code CLOB}, {@code NCLOB} and {@code BLOB} types. The type is
 * matched by its name, not by its JDBC type, because an object type or {@code ANYDATA} has the JDBC type of a number.
 * {@code XMLTYPE}, {@code BFILE}, {@code LONG} and the other types are not in the list.
 *
 */
final class UnsupportedRowTables {

    private static final Set<String> TYPES = Set.of(
            "NUMBER", "FLOAT", "BINARY_FLOAT", "BINARY_DOUBLE", "INTEGER", "INT", "SMALLINT", "DECIMAL", "NUMERIC", "REAL", "DOUBLE PRECISION",
            "CHAR", "NCHAR", "VARCHAR", "VARCHAR2", "NVARCHAR2", "DATE", "TIMESTAMP", "TIMESTAMP WITH TIME ZONE", "TIMESTAMP WITH LOCAL TIME ZONE",
            "INTERVAL YEAR TO MONTH", "INTERVAL DAY TO SECOND", "RAW", "ROWID", "UROWID", "CLOB", "NCLOB", "BLOB");

    private UnsupportedRowTables() {
    }

    /**
     * @param table the table of the row, may be {@code null}
     * @return whether the table is known and all its columns have a data type of the list
     */
    static boolean isStored(Table table) {
        if (table == null || table.columns().isEmpty()) {
            return false;
        }
        for (Column column : table.columns()) {
            if (!isStored(column.typeName())) {
                return false;
            }
        }
        return true;
    }

    static boolean isStored(String typeName) {
        if (typeName == null) {
            return false;
        }
        // The type names carry a precision, as TIMESTAMP(6) WITH TIME ZONE or INTERVAL DAY(2) TO SECOND(6)
        final String name = typeName.toUpperCase(Locale.ROOT).replaceAll("\\([^)]*\\)", "").replaceAll("\\s+", " ").trim();
        return TYPES.contains(name);
    }
}
