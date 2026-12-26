/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.buffered;

import java.util.BitSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.IntPredicate;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.connector.oracle.OracleDatabaseSchema;
import io.debezium.connector.oracle.logminer.events.EventType;
import io.debezium.connector.oracle.logminer.events.LogMinerEventRow;
import io.debezium.connector.oracle.logminer.events.RowIdCodec;
import io.debezium.relational.Column;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;

/**
 * The {@code UNSUPPORTED} rows of a transaction, which are not stored as events.
 * <p>
 * LogMiner returns the undo of a change to a piece of a chained row other than the first one as an {@code UNSUPPORTED}
 * row with the undo flag. It names the row, but not the change it undoes, and it can come before or after other
 * changes of that row. So the undone change is only known when the row has a single change in the whole transaction:
 * that {@code UPDATE} is left out. When there are more, all of them are kept and a warning is logged, as leaving out
 * the wrong one would lose a committed change.
 * <p>
 * The rule needs every change of the row to be seen, so nothing is left out for a transaction that was not read from
 * its start, and for a table with a column that LogMiner does not return as part of an ordinary change. It is also
 * dropped for a transaction with such rows of more than {@value #MAX_ROWS} rows, to bound the memory they take.
 */
final class UnsupportedUndoRows {

    private static final Logger LOGGER = LoggerFactory.getLogger(UnsupportedUndoRows.class);

    // Matched by name, as an object type or ANYDATA has the JDBC type of a number
    private static final Set<String> TYPES = Set.of(
            "NUMBER", "FLOAT", "BINARY_FLOAT", "BINARY_DOUBLE", "INTEGER", "INT", "SMALLINT", "DECIMAL", "NUMERIC", "REAL", "DOUBLE PRECISION",
            "CHAR", "NCHAR", "VARCHAR", "VARCHAR2", "NVARCHAR2", "DATE", "TIMESTAMP", "TIMESTAMP WITH TIME ZONE", "TIMESTAMP WITH LOCAL TIME ZONE",
            "INTERVAL YEAR TO MONTH", "INTERVAL DAY TO SECOND", "RAW", "ROWID", "UROWID");

    private static final Set<String> STRING_TYPES = Set.of("VARCHAR", "VARCHAR2", "NVARCHAR2");

    // A longer RAW is stored as a LOB
    private static final int MAX_STANDARD_RAW_BYTES = 2000;

    // With MAX_STRING_SIZE=EXTENDED a longer string column can take more than 4000 bytes, in any length semantics
    // and character set, and is then stored as a LOB. The byte length of a column is not relied on: it may be
    // unknown, or derived from a DDL statement and the length semantics of the database rather than of its session.
    private static final int MAX_ALWAYS_INLINE_STRING_LENGTH = 1000;

    // The rows are on the heap whatever the buffer type, so a transaction is only tracked up to this many of them
    static final int MAX_ROWS = 100_000;

    /**
     * Whether the changes of a table's rows can be resolved, which is determined once for each table definition.
     */
    static final class Tables {
        private final boolean extendedStrings;
        private final Map<TableId, Definition> definitions = new HashMap<>();

        Tables(boolean extendedStrings) {
            this.extendedStrings = extendedStrings;
        }

        /**
         * @param tableId the id of a mined row
         * @param table the current definition of the table, a schema change replaces the instance
         */
        Definition of(TableId tableId, Table table) {
            Definition definition = definitions.get(tableId);
            if (definition == null || definition.table() != table) {
                // The id is shared by all rows noted for the table
                definition = new Definition(tableId, table, isResolvable(table, extendedStrings));
                definitions.put(tableId, definition);
            }
            return definition;
        }
    }

    record Definition(TableId tableId, Table table, boolean resolvable) {
    }

    /**
     * @param accepted the filter that leaves out the changes undone by ordinary undo rows
     * @param undone the positions of the changes that are left out as well
     */
    record Filter(IntPredicate accepted, BitSet undone) implements IntPredicate {
        @Override
        public boolean test(int position) {
            return accepted.test(position) && !undone.get(position);
        }

        /**
         * @return identifies the changes left out in addition, {@code null} if there are none
         */
        Long rolledBackChangesHash() {
            return hash(undone);
        }
    }

    /**
     * Identifies the changes that are left out of a transaction. The events are numbered as they are dispatched, so a
     * number from an earlier run only applies if the same changes were left out. The hash is kept in the offsets, so
     * the algorithm must not change.
     *
     * @param positions the positions of the changes
     * @return the hash, {@code null} if there are none
     */
    static Long hash(BitSet positions) {
        if (positions.isEmpty()) {
            return null;
        }
        long hash = 0;
        for (int position = positions.nextSetBit(0); position >= 0; position = positions.nextSetBit(position + 1)) {
            // The finalizer of SplitMix64, which maps no two values to the same one
            hash += (position + 1) * 0x9E3779B97F4A7C15L;
            hash = (hash ^ (hash >>> 30)) * 0xBF58476D1CE4E5B9L;
            hash = (hash ^ (hash >>> 27)) * 0x94D049BB133111EBL;
            hash ^= hash >>> 31;
        }
        return hash;
    }

    private static final class Row {
        private TableId table;
        private int undoRows;
        private int undoPosition;
        // Changes that are not stored as events
        private int changes;
        // Changes in the buffer, counted again each time a filter is created
        private int bufferedChanges;
        private int change;
        private boolean emitted;
    }

    private Map<RowIdCodec.Packed, Row> rows = new HashMap<>();
    // Tables that have had a definition that cannot be resolved while the transaction was mined
    private final Set<TableId> unresolvableTables = new HashSet<>();
    private boolean incomplete;
    private boolean tooManyRows;

    /**
     * Notes a row that is not stored as an event: an {@code UNSUPPORTED} row, or a change without redo SQL.
     *
     * @param event the mined row, should not be {@code null}
     * @param definition the table of the row, may be {@code null}
     * @param position the position that the next event of the transaction is stored at
     */
    void add(LogMinerEventRow event, Definition definition, int position) {
        if (tooManyRows) {
            return;
        }

        final String rowId = event.getRowId();
        if (definition == null || rowId == null || rowId.length() != 18 || rowId.endsWith(RowIdCodec.EMPTY_ROW_ID_SUFFIX)) {
            // A change of an unknown row can be the one that a later row undoes
            incomplete |= !event.isRollbackFlag();
        }
        else if (!definition.resolvable()) {
            unresolvableTables.add(definition.tableId());
        }
        else {
            final RowIdCodec.Packed key = RowIdCodec.encode(rowId);

            Row row = rows.get(key);
            if (row == null) {
                if (rows.size() >= MAX_ROWS) {
                    tooManyRows = true;
                    rows = new HashMap<>();
                    LOGGER.warn("Transaction '{}' has UNSUPPORTED rows or changes without redo SQL for more than {} rows, too many to keep "
                            + "track of. No change of the transaction is left out because of an UNSUPPORTED row, so undone changes "
                            + "may be emitted. Manual investigation is required.", event.getTransactionId(), MAX_ROWS);
                    return;
                }

                row = new Row();
                rows.put(key, row);
            }

            row.table = definition.tableId();
            if (event.isRollbackFlag()) {
                row.undoRows++;
                row.undoPosition = position;
            }
            else {
                row.changes++;
            }
        }
    }

    /**
     * Marks that changes of the transaction may be missing from the buffer.
     */
    void markIncomplete() {
        incomplete = true;
    }

    /**
     * Forgets the rows, as the transaction is read again from its start.
     */
    void clear() {
        rows.clear();
    }

    /**
     * Creates the filter of event positions that also leaves out the changes that the rows undo.
     *
     * @param transactionId the transaction id
     * @param tx the events of the transaction, may be {@code null} when it has none
     * @param accepted the filter that leaves out the changes undone by ordinary undo rows
     * @return the filter, accepting the positions of the events to supply, never {@code null}
     */
    Filter filter(String transactionId, OracleEventFormat tx, IntPredicate accepted) {
        if (rows.isEmpty() || tx == null) {
            return new Filter(accepted, new BitSet());
        }

        for (Row row : rows.values()) {
            row.bufferedChanges = 0;
            row.emitted = false;
        }

        final Set<TableId> tablesWithoutRowIds = new HashSet<>();
        for (int id = 0; id < tx.count(); id++) {
            if (tx.isRollback(id) || PartialRollbackFilter.isInternal(tx.eventType(id))) {
                continue;
            }

            if (tx.hasEmptyRowLocation(id)) {
                tablesWithoutRowIds.add(tx.tableId(id));
                continue;
            }

            final Row row = rows.get(tx.rowId(id));
            if (row != null) {
                // A change that an ordinary undo has already left out counts as well
                row.bufferedChanges++;
                row.change = id;
                row.emitted |= accepted.test(id);
            }
        }

        final BitSet undone = new BitSet(tx.count());
        int unresolved = 0;
        String example = null;
        for (Map.Entry<RowIdCodec.Packed, Row> entry : rows.entrySet()) {
            final Row row = entry.getValue();
            if (row.undoRows == 0 || !row.emitted) {
                continue;
            }

            if (!incomplete && row.undoRows == 1 && row.changes == 0 && row.bufferedChanges == 1 && row.change < row.undoPosition
                    && tx.eventType(row.change) == EventType.UPDATE && row.table.equals(tx.tableId(row.change))
                    && !tablesWithoutRowIds.contains(row.table) && !unresolvableTables.contains(row.table)) {
                undone.set(row.change);
            }
            else if (unresolved++ == 0) {
                example = "row id '" + RowIdCodec.decode(entry.getKey()) + "' of table '" + row.table + "'";
            }
        }
        if (unresolved > 0) {
            LOGGER.warn("Transaction '{}' undoes changes of {} row(s) that cannot be told apart from its other changes, so all of them are "
                    + "emitted, for example of {}. Manual investigation is required.", transactionId, unresolved, example);
        }

        return new Filter(accepted, undone);
    }

    /**
     * @return whether LogMiner returns every change of the table's rows as an {@code INSERT}, {@code UPDATE} or {@code DELETE}
     */
    static boolean isResolvable(Table table, boolean extendedStrings) {
        return !table.columns().isEmpty() && table.columns().stream().allMatch(column -> isResolvable(column, extendedStrings));
    }

    private static boolean isResolvable(Column column, boolean extendedStrings) {
        if (column.typeName() == null || OracleDatabaseSchema.isNullReplacedByUnavailableValue(column)) {
            return false;
        }
        // The type names carry a precision, as TIMESTAMP(6) WITH TIME ZONE or INTERVAL DAY(2) TO SECOND(6)
        final String type = column.typeName().toUpperCase(Locale.ROOT).replaceAll("\\([^)]*\\)", "").replaceAll("\\s+", " ").trim();
        if (type.equals("RAW")) {
            return column.length() <= MAX_STANDARD_RAW_BYTES;
        }
        if (extendedStrings && STRING_TYPES.contains(type)) {
            return column.length() != Column.UNSET_INT_VALUE && column.length() <= MAX_ALWAYS_INLINE_STRING_LENGTH;
        }
        return TYPES.contains(type);
    }
}
