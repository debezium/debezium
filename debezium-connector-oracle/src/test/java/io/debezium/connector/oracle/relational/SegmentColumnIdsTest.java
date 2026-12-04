/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.relational;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.debezium.connector.oracle.antlr.OracleDdlParser;
import io.debezium.doc.FixFor;
import io.debezium.relational.Column;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import io.debezium.relational.Tables;

public class SegmentColumnIdsTest {

    private static final TableId TABLE_ID = new TableId("ORCLPDB1", "DEBEZIUM", "TEST");

    private OracleDdlParser parser;
    private Tables tables;

    @BeforeEach
    void beforeEach() {
        parser = new OracleDdlParser();
        parser.setCurrentDatabase(TABLE_ID.catalog());
        parser.setCurrentSchema(TABLE_ID.schema());
        tables = new Tables(false, OracleRelationalMetadataFactory.INSTANCE);
        parser.parse("CREATE TABLE TEST (ID NUMBER(9) PRIMARY KEY, A VARCHAR2(30), B VARCHAR2(30))", tables);
    }

    @Test
    @FixFor("debezium/dbz#1283")
    void shouldApplyPositionsAndCollectHiddenOnes() {
        // B was added with a default to a table with rows, so Oracle stored its default in hidden column 3
        final OracleTable table = apply(Map.of("ID", 1, "A", 2, "SYS_NC00003$", 3, "B", 4));

        assertThat(table.hasSegmentColumnIds()).isTrue();
        assertSegmentColumnIds(table, 1, 2, 4);
        assertThat(table.hiddenSegmentColumnIds()).containsExactly(3);
        assertThat(table.primaryKeyColumnNames()).containsExactly("ID");
    }

    @Test
    @FixFor("debezium/dbz#1283")
    void shouldGiveVirtualColumnsPositionZeroAndNotTreatThemAsHidden() {
        final OracleTable table = apply(Map.of("ID", 1, "A", 2, "B", 3, "V", 0));

        assertThat(table.hasSegmentColumnIds()).isTrue();
        assertThat(table.hiddenSegmentColumnIds()).isEmpty();
    }

    @Test
    @FixFor("debezium/dbz#1283")
    void shouldNotApplyPositionsWhenAColumnHasNone() {
        final OracleTable table = apply(Map.of("ID", 1, "A", 2));

        assertThat(table.hasSegmentColumnIds()).isFalse();
        assertThat(SegmentColumnIds.hasAny(table)).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#1283")
    void shouldClearPositions() {
        final OracleTable table = (OracleTable) SegmentColumnIds.clear(apply(Map.of("ID", 1, "A", 2, "SYS_NC00003$", 3, "B", 4)));

        assertThat(SegmentColumnIds.hasAny(table)).isFalse();
        assertSegmentColumnIds(table, Column.UNSET_INT_VALUE, Column.UNSET_INT_VALUE, Column.UNSET_INT_VALUE);
    }

    @Test
    @FixFor("debezium/dbz#1283")
    void shouldCarryPositionsOverRenameAndModify() {
        final Table before = store(apply(Map.of("ID", 1, "A", 2, "SYS_NC00003$", 3, "B", 4)));

        parser.parse("ALTER TABLE TEST RENAME COLUMN A TO A2", tables);
        final OracleTable renamed = carryOver(before);
        assertThat(renamed.hasSegmentColumnIds()).isTrue();
        assertThat(renamed.columnWithName("A2").unwrap(OracleColumn.class).segmentColumnId()).isEqualTo(2);
        assertThat(renamed.hiddenSegmentColumnIds()).containsExactly(3);

        store(renamed);
        parser.parse("ALTER TABLE TEST MODIFY (B VARCHAR2(50))", tables);
        final OracleTable modified = carryOver(renamed);
        assertThat(modified.hasSegmentColumnIds()).isTrue();
        assertThat(modified.columnWithName("B").unwrap(OracleColumn.class).segmentColumnId()).isEqualTo(4);
        assertThat(modified.columnWithName("B").length()).isEqualTo(50);
    }

    @Test
    @FixFor("debezium/dbz#1283")
    void shouldClearPositionsWhenAColumnIsAdded() {
        final Table before = store(apply(Map.of("ID", 1, "A", 2, "B", 3)));

        parser.parse("ALTER TABLE TEST ADD (C VARCHAR2(30) DEFAULT 'x')", tables);

        assertThat(SegmentColumnIds.hasAny(carryOver(before))).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#1283")
    void shouldClearPositionsWhenAColumnIsDropped() {
        final Table before = store(apply(Map.of("ID", 1, "A", 2, "B", 3)));

        parser.parse("ALTER TABLE TEST DROP COLUMN A", tables);

        assertThat(SegmentColumnIds.hasAny(carryOver(before))).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#1283")
    void shouldNotCarryOverFromATableWithoutPositions() {
        final Table before = tables.forTable(TABLE_ID);

        parser.parse("ALTER TABLE TEST RENAME COLUMN A TO A2", tables);

        assertThat(carryOver(before).hasSegmentColumnIds()).isFalse();
    }

    private OracleTable apply(Map<String, Integer> segmentColumnIds) {
        return (OracleTable) SegmentColumnIds.apply(tables.forTable(TABLE_ID), segmentColumnIds);
    }

    private Table store(Table table) {
        tables.overwriteTable(table);
        return table;
    }

    private OracleTable carryOver(Table before) {
        return (OracleTable) SegmentColumnIds.carryOver(before, tables.forTable(TABLE_ID));
    }

    private static void assertSegmentColumnIds(Table table, int... segmentColumnIds) {
        assertThat(table.columns()).hasSize(segmentColumnIds.length);
        for (int i = 0; i < segmentColumnIds.length; i++) {
            assertThat(table.columns().get(i).unwrap(OracleColumn.class).segmentColumnId()).isEqualTo(segmentColumnIds[i]);
        }
    }
}
