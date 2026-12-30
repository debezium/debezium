/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.relational;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Types;
import java.util.Set;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.debezium.connector.oracle.OracleConnectorConfig;
import io.debezium.connector.oracle.antlr.OracleDdlParser;
import io.debezium.connector.oracle.util.TestHelper;
import io.debezium.doc.FixFor;
import io.debezium.document.Document;
import io.debezium.relational.Column;
import io.debezium.relational.ColumnEditor;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import io.debezium.relational.Tables;
import io.debezium.relational.history.JsonTableChangeSerializer;

/**
 * Verifies that the Oracle connector creates, edits and recovers its tables and columns as
 * {@link OracleTable} and {@link OracleColumn} instances.
 *
 * @author Chris Cranford
 */
public class OracleRelationalMetadataFactoryTest {

    private static final TableId TABLE_ID = new TableId("ORCLPDB1", "DEBEZIUM", "TEST");

    private OracleDdlParser parser;
    private Tables tables;

    @BeforeEach
    void beforeEach() {
        parser = new OracleDdlParser();
        parser.setCurrentDatabase(TABLE_ID.catalog());
        parser.setCurrentSchema(TABLE_ID.schema());
        tables = new Tables(false, OracleRelationalMetadataFactory.INSTANCE);
    }

    @Test
    @FixFor("debezium/dbz#2843")
    void shouldUseOracleFactoryFromConnectorConfig() {
        final OracleConnectorConfig config = new OracleConnectorConfig(TestHelper.defaultConfig().build());
        assertThat(config.getRelationalMetadataFactory()).isSameAs(OracleRelationalMetadataFactory.INSTANCE);
    }

    @Test
    @FixFor("debezium/dbz#2843")
    void shouldCreateOracleTypesWhenParsingCreateAndAlterTable() {
        parser.parse("CREATE TABLE TEST (ID NUMBER(9) PRIMARY KEY, DATA VARCHAR2(50))", tables);
        assertOracleTypes(tables.forTable(TABLE_ID), "ID", "DATA");

        parser.parse("ALTER TABLE TEST ADD (DATA2 NUMBER(5), DATA3 DATE)", tables);
        assertOracleTypes(tables.forTable(TABLE_ID), "ID", "DATA", "DATA2", "DATA3");

        parser.parse("ALTER TABLE TEST RENAME COLUMN DATA TO DATA1", tables);
        assertOracleTypes(tables.forTable(TABLE_ID), "ID", "DATA1", "DATA2", "DATA3");
    }

    @Test
    @FixFor("debezium/dbz#2843")
    void shouldKeepOracleTypesWhenEditing() {
        parser.parse("CREATE TABLE TEST (ID NUMBER(9) PRIMARY KEY, DATA VARCHAR2(50))", tables);
        final Table table = tables.forTable(TABLE_ID);

        assertThat(table.edit().create()).isInstanceOf(OracleTable.class).isEqualTo(table);
        assertThat(table.columnWithName("DATA").edit().create()).isInstanceOf(OracleColumn.class);
    }

    @Test
    @FixFor("debezium/dbz#2843")
    void shouldRecoverOracleTypesFromSchemaHistoryDocument() {
        parser.parse("CREATE TABLE TEST (ID NUMBER(9) PRIMARY KEY, DATA VARCHAR2(50))", tables);
        final Table table = tables.forTable(TABLE_ID);

        final JsonTableChangeSerializer serializer = OracleRelationalMetadataFactory.INSTANCE.jsonTableChangesSerializer();
        final Table recovered = serializer.fromDocument(TABLE_ID, serializer.toDocument(table));

        assertOracleTypes(recovered, "ID", "DATA");
        assertThat(recovered).isEqualTo(table);
    }

    @Test
    @FixFor("debezium/dbz#2843")
    void shouldNotEqualBaseTypesWithSameState() {
        final Column column = dataColumn(OracleRelationalMetadataFactory.INSTANCE.columnEditor());
        final Column plainColumn = dataColumn(Column.editor());
        assertThat(column).isNotEqualTo(plainColumn);
        assertThat(plainColumn).isNotEqualTo(column);

        final Table table = OracleRelationalMetadataFactory.INSTANCE.tableEditor().tableId(TABLE_ID).addColumn(column).create();
        final Table plainTable = Table.editor().tableId(TABLE_ID).addColumn(column).create();
        assertThat(table).isNotEqualTo(plainTable);
        assertThat(plainTable).isNotEqualTo(table);
    }

    @Test
    @FixFor("debezium/dbz#2794")
    void shouldKeepOctetLengthWhenCreatingAndEditing() {
        final OracleColumn column = varcharColumn(8000);
        assertThat(column.octetLength()).isEqualTo(8000);
        assertThat(column.edit().octetLength()).isEqualTo(8000);
        assertThat(column.edit().create()).isEqualTo(column);
        assertThat(column.toString()).contains("OCTET_LENGTH 8000");

        final OracleColumn unset = varcharColumn(Column.UNSET_INT_VALUE);
        assertThat(unset.octetLength()).isEqualTo(Column.UNSET_INT_VALUE);
        assertThat(unset.toString()).doesNotContain("OCTET_LENGTH");
    }

    @Test
    @FixFor("debezium/dbz#2794")
    void shouldIncludeOctetLengthInEquality() {
        final OracleColumn column = varcharColumn(8000);
        final OracleColumn other = column.edit().octetLength(2000).create();
        assertThat(other).isNotEqualTo(column);
        assertThat(column).isNotEqualTo(other);
        assertThat(column.edit().create().hashCode()).isEqualTo(column.hashCode());
    }

    @Test
    @FixFor("debezium/dbz#2794")
    void shouldRoundTripOctetLengthThroughSchemaHistoryDocument() {
        final Table table = OracleRelationalMetadataFactory.INSTANCE.tableEditor()
                .tableId(TABLE_ID)
                .addColumn(varcharColumn(8000))
                .addColumn(OracleRelationalMetadataFactory.INSTANCE.columnEditor()
                        .name("ID").type("NUMBER").jdbcType(Types.NUMERIC).length(9).position(2)
                        .create())
                .create();

        final JsonTableChangeSerializer serializer = OracleRelationalMetadataFactory.INSTANCE.jsonTableChangesSerializer();
        assertThat(serializer).isInstanceOf(OracleJsonTableChangeSerializer.class);

        final Document document = serializer.toDocument(table);
        final Document dataColumn = document.getArray("columns").get(0).asDocument();
        assertThat(dataColumn.getDocument(OracleJsonTableChangeSerializer.ORACLE_KEY).getInteger(OracleJsonTableChangeSerializer.OCTET_LENGTH_KEY))
                .isEqualTo(8000);
        assertThat(document.getArray("columns").get(1).asDocument().has(OracleJsonTableChangeSerializer.ORACLE_KEY)).isFalse();

        final Table recovered = serializer.fromDocument(TABLE_ID, document);
        assertThat(recovered).isEqualTo(table);
        assertThat(recovered.columnWithName("DATA").unwrap(OracleColumn.class).octetLength()).isEqualTo(8000);
        assertThat(recovered.columnWithName("ID").unwrap(OracleColumn.class).octetLength()).isEqualTo(Column.UNSET_INT_VALUE);
    }

    @Test
    @FixFor("debezium/dbz#2794")
    void shouldLeaveOctetLengthUnsetWhenReadingLegacySchemaHistoryDocument() {
        final Table table = OracleRelationalMetadataFactory.INSTANCE.tableEditor()
                .tableId(TABLE_ID)
                .addColumn(varcharColumn(8000))
                .create();

        // A document written by the base serializer has no Oracle entry, like history from older versions
        final Document legacy = new JsonTableChangeSerializer().toDocument(table);
        final Table recovered = OracleRelationalMetadataFactory.INSTANCE.jsonTableChangesSerializer().fromDocument(TABLE_ID, legacy);

        final OracleColumn column = recovered.columnWithName("DATA").unwrap(OracleColumn.class);
        assertThat(column.octetLength()).isEqualTo(Column.UNSET_INT_VALUE);
        assertThat(column.length()).isEqualTo(2000);
        assertThat(column.typeName()).isEqualTo("VARCHAR2");
        assertThat(column.jdbcType()).isEqualTo(Types.VARCHAR);
    }

    @Test
    @FixFor("debezium/dbz#1283")
    void shouldKeepSegmentColumnIdsWhenCreatingAndEditing() {
        final OracleTable table = segmentTable(3, 4, Set.of(2));
        assertThat(table.hasSegmentColumnIds()).isTrue();
        assertThat(table.hiddenSegmentColumnIds()).containsExactly(2);
        assertThat(table.columnWithName("ID").unwrap(OracleColumn.class).segmentColumnId()).isEqualTo(3);
        assertThat(table.edit().create()).isEqualTo(table);
        assertThat(table.edit().hiddenSegmentColumnIds()).containsExactly(2);
        assertThat(table.columnWithName("ID").unwrap(OracleColumn.class).edit().segmentColumnId()).isEqualTo(3);
        assertThat(table.toString()).contains("SEGMENT_COLUMN_ID 3").contains("hidden segment column ids: [2]");
    }

    @Test
    @FixFor("debezium/dbz#1283")
    void shouldOnlyHaveSegmentColumnIdsWhenEveryColumnHasOne() {
        assertThat(segmentTable(1, Column.UNSET_INT_VALUE, Set.of()).hasSegmentColumnIds()).isFalse();
        assertThat(segmentTable(Column.UNSET_INT_VALUE, Column.UNSET_INT_VALUE, Set.of()).hasSegmentColumnIds()).isFalse();
        // A virtual column has no position in the row data, which is known rather than missing
        assertThat(segmentTable(1, 0, Set.of()).hasSegmentColumnIds()).isTrue();
        assertThat(((OracleTable) OracleRelationalMetadataFactory.INSTANCE.tableEditor().tableId(TABLE_ID).create()).hasSegmentColumnIds()).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#1283")
    void shouldIncludeSegmentColumnIdsInEquality() {
        final OracleTable table = segmentTable(1, 2, Set.of(3));
        assertThat(segmentTable(1, 2, Set.of())).isNotEqualTo(table);
        assertThat(segmentTable(1, 4, Set.of(3))).isNotEqualTo(table);
        assertThat(segmentTable(1, 2, Set.of(3))).isEqualTo(table).hasSameHashCodeAs(table);

        final OracleColumn column = table.columnWithName("ID").unwrap(OracleColumn.class);
        assertThat(column.edit().segmentColumnId(5).create()).isNotEqualTo(column);
    }

    @Test
    @FixFor("debezium/dbz#1283")
    void shouldRoundTripSegmentColumnIdsThroughSchemaHistoryDocument() {
        final OracleTable table = segmentTable(3, 0, Set.of(1, 2));

        final JsonTableChangeSerializer serializer = OracleRelationalMetadataFactory.INSTANCE.jsonTableChangesSerializer();
        final Document document = serializer.toDocument(table);
        assertThat(document.getDocument(OracleJsonTableChangeSerializer.ORACLE_KEY).getArray(OracleJsonTableChangeSerializer.HIDDEN_SEGMENT_COLUMN_IDS_KEY).size())
                .isEqualTo(2);

        final OracleTable recovered = (OracleTable) serializer.fromDocument(TABLE_ID, document);
        assertThat(recovered).isEqualTo(table);
        assertThat(recovered.hiddenSegmentColumnIds()).containsExactly(1, 2);
        assertThat(recovered.columnWithName("ID").unwrap(OracleColumn.class).segmentColumnId()).isEqualTo(3);
        assertThat(recovered.columnWithName("DATA").unwrap(OracleColumn.class).segmentColumnId()).isZero();
    }

    @Test
    @FixFor("debezium/dbz#1283")
    void shouldLeaveSegmentColumnIdsUnsetWhenReadingLegacySchemaHistoryDocument() {
        // A document written by the base serializer has no Oracle entry, like history from older versions
        final Document legacy = new JsonTableChangeSerializer().toDocument(segmentTable(3, 4, Set.of(2)));
        final OracleTable recovered = (OracleTable) OracleRelationalMetadataFactory.INSTANCE.jsonTableChangesSerializer().fromDocument(TABLE_ID, legacy);

        assertThat(recovered.hasSegmentColumnIds()).isFalse();
        assertThat(recovered.hiddenSegmentColumnIds()).isEmpty();
        assertThat(recovered.columnWithName("ID").unwrap(OracleColumn.class).segmentColumnId()).isEqualTo(Column.UNSET_INT_VALUE);
    }

    private static OracleTable segmentTable(int idSegmentColumnId, int dataSegmentColumnId, Set<Integer> hiddenSegmentColumnIds) {
        final OracleColumnEditor id = OracleRelationalMetadataFactory.INSTANCE.columnEditor();
        id.name("ID").type("NUMBER").jdbcType(Types.NUMERIC).length(9).position(1).optional(false);
        final OracleColumnEditor data = OracleRelationalMetadataFactory.INSTANCE.columnEditor();
        data.name("DATA").type("VARCHAR2").jdbcType(Types.VARCHAR).length(50).position(2).optional(false);
        final OracleTableEditor editor = OracleRelationalMetadataFactory.INSTANCE.tableEditor().hiddenSegmentColumnIds(hiddenSegmentColumnIds);
        editor.tableId(TABLE_ID)
                .addColumn(id.segmentColumnId(idSegmentColumnId).create())
                .addColumn(data.segmentColumnId(dataSegmentColumnId).create());
        return editor.create();
    }

    private static OracleColumn varcharColumn(int octetLength) {
        final OracleColumnEditor editor = OracleRelationalMetadataFactory.INSTANCE.columnEditor();
        // Not optional, because editing an optional column without a default adds an implicit NULL default
        editor.name("DATA").type("VARCHAR2").jdbcType(Types.VARCHAR).length(2000).position(1).optional(false);
        return editor.octetLength(octetLength).create();
    }

    private static Column dataColumn(ColumnEditor editor) {
        return editor.name("DATA").type("VARCHAR2").jdbcType(Types.VARCHAR).length(50).create();
    }

    private static void assertOracleTypes(Table table, String... columnNames) {
        assertThat(table).isInstanceOf(OracleTable.class);
        assertThat(table.retrieveColumnNames()).containsExactly(columnNames);
        assertThat(table.columns()).allMatch(OracleColumn.class::isInstance);
    }
}
