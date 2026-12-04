/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

import io.debezium.connector.oracle.relational.OracleColumn;
import io.debezium.connector.oracle.relational.OracleTable;
import io.debezium.relational.Column;
import io.debezium.relational.Table;

/**
 * The changes to {@code SYS.COL$} of a transaction, by the object number of the table they change, which are
 * applied along with the schema changes of the transaction, so that a table changed by DDL keeps the row data
 * positions of its columns, see {@link io.debezium.connector.oracle.relational.OracleColumn#segmentColumnId()}.
 * <p>
 * Oracle records the changes to {@code SYS.COL$} of a DDL statement either before or after the statement itself,
 * so they are only applied once all of the transaction's changes are known.
 *
 * @author Chris Cranford
 */
public class ColumnDictionaryChanges {

    private final Map<Long, List<ColumnDictionaryChange>> changesByObjectId = new LinkedHashMap<>();
    private final Set<Long> appliedObjectIds = new HashSet<>();
    private boolean incomplete;

    /**
     * Adds a change, in the order of the redo.
     *
     * @param change the change, should not be {@code null}
     */
    public void add(ColumnDictionaryChange change) {
        changesByObjectId.computeIfAbsent(change.objectId(), id -> new ArrayList<>()).add(change);
    }

    /**
     * Records that a change of the transaction could not be parsed and was left out. The table it changes is
     * unknown, so the changes can no longer tell the positions of any table: none are applied, and the positions
     * of every table that the remaining changes renumber are cleared.
     */
    public void markIncomplete() {
        incomplete = true;
    }

    /**
     * @return whether there are no changes
     */
    public boolean isEmpty() {
        return changesByObjectId.isEmpty();
    }

    /**
     * Forgets every change.
     */
    public void clear() {
        changesByObjectId.clear();
        appliedObjectIds.clear();
        incomplete = false;
    }

    /**
     * Computes the row data positions of a table's columns after the changes, for a schema change of the table,
     * and records that the changes of the table were applied with it.
     * <p>
     * The changes are only applied to a table that is created by the schema change or that has positions for all
     * of its columns; any other table has no positions to keep.
     *
     * @param objectId the object number of the table
     * @param before the table before the schema change, {@code null} if the schema change creates it
     * @return the positions by column name, including those of hidden columns and {@code 0} for virtual columns, or
     *         {@code null} if there are no changes for the table, it has no positions, or the changes are
     *         {@link #markIncomplete() incomplete}
     */
    public Map<String, Integer> applyTo(long objectId, Table before) {
        final List<ColumnDictionaryChange> changes = changesByObjectId.get(objectId);
        if (changes == null || incomplete) {
            return null;
        }
        appliedObjectIds.add(objectId);

        // The position of every column with one, the name of a hidden column being unknown
        final Map<Integer, String> namesBySegmentColumnId = new TreeMap<>();
        final Map<String, Integer> virtualColumns = new HashMap<>();
        if (before != null) {
            if (!(before instanceof OracleTable oracleTable) || !oracleTable.hasSegmentColumnIds()) {
                return null;
            }
            for (Column column : before.columns()) {
                final int segmentColumnId = ((OracleColumn) column).segmentColumnId();
                if (segmentColumnId > 0) {
                    namesBySegmentColumnId.put(segmentColumnId, column.name());
                }
                else {
                    virtualColumns.put(column.name(), 0);
                }
            }
            oracleTable.hiddenSegmentColumnIds().forEach(id -> namesBySegmentColumnId.put(id, null));
        }

        for (ColumnDictionaryChange change : changes) {
            if (!change.changesSegmentColumnIds()) {
                if (change.previousSegmentColumnId() == ColumnDictionaryChange.NONE && change.segmentColumnId() == 0) {
                    virtualColumns.put(change.name(), 0);
                }
                else if (change.previousSegmentColumnId() == 0 && change.segmentColumnId() == ColumnDictionaryChange.NONE) {
                    virtualColumns.remove(change.name());
                }
                continue;
            }
            final String name = change.previousSegmentColumnId() > 0
                    ? namesBySegmentColumnId.remove(change.previousSegmentColumnId())
                    : change.name();
            if (change.segmentColumnId() > 0) {
                namesBySegmentColumnId.put(change.segmentColumnId(), name != null ? name : change.name());
            }
        }

        final Map<String, Integer> segmentColumnIds = new HashMap<>(virtualColumns);
        namesBySegmentColumnId.forEach((segmentColumnId, name) -> {
            // A hidden column keeps an unknown name, which no column of the table has
            segmentColumnIds.put(name != null ? name : "#" + segmentColumnId, segmentColumnId);
        });
        return segmentColumnIds;
    }

    /**
     * Records that the changes of a table were applied with a schema change before, such as one that is skipped
     * because it was already sent before the connector restarted.
     *
     * @param objectId the object number of the table
     */
    public void markApplied(long objectId) {
        appliedObjectIds.add(objectId);
    }

    /**
     * Records that the schema change the positions of a table were computed for was not applied after all, for
     * example because its DDL could not be parsed, so that the table's positions are cleared.
     *
     * @param objectId the object number of the table
     */
    public void markNotApplied(long objectId) {
        appliedObjectIds.remove(objectId);
    }

    /**
     * @return the object numbers of the tables whose positions the changes renumbered without a schema change of
     *         the table being applied with them, such as one made by an excluded user or one that could not be parsed
     */
    public Set<Long> getObjectIdsChangedWithoutSchemaChange() {
        final Set<Long> objectIds = new HashSet<>();
        changesByObjectId.forEach((objectId, changes) -> {
            if ((incomplete || !appliedObjectIds.contains(objectId)) && changes.stream().anyMatch(ColumnDictionaryChange::changesSegmentColumnIds)) {
                objectIds.add(objectId);
            }
        });
        return objectIds;
    }
}
