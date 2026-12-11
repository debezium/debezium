/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.debezium.config.Configuration;
import io.debezium.connector.oracle.OracleConnectorConfig;
import io.debezium.connector.oracle.antlr.OracleDdlParser;
import io.debezium.connector.oracle.logminer.parser.ColumnDictionaryChangeParser;
import io.debezium.connector.oracle.relational.OracleColumn;
import io.debezium.connector.oracle.relational.OracleRelationalMetadataFactory;
import io.debezium.connector.oracle.relational.OracleTable;
import io.debezium.connector.oracle.relational.SegmentColumnIds;
import io.debezium.doc.FixFor;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import io.debezium.relational.Tables;

/**
 * Tests the changes to {@code SYS.COL$} with the redo that Oracle 19.3 recorded for a table that was created, given a
 * column with a default value and another column, and then had the column with the default value dropped.
 */
public class ColumnDictionaryChangesTest {

    private static final long OBJECT_ID = 188452L;
    private static final TableId TABLE_ID = new TableId("ORCLPDB1", "DEBEZIUM", "T2843_GRANT");

    private static final String CREATE_ID = "insert into \"SYS\".\"COL$\"(\"OBJ#\",\"COL#\",\"SEGCOL#\",\"SEGCOLLENGTH\",\"OFFSET\",\"NAME\",\"TYPE#\",\"LENGTH\",\"FIXEDSTORAGE\",\"PRECISION#\",\"SCALE\",\"NULL$\",\"DEFLENGTH\",\"DEFAULT$\",\"INTCOL#\",\"PROPERTY\",\"CHARSETID\",\"CHARSETFORM\",\"EVALEDITION#\",\"UNUSABLEBEFORE#\",\"UNUSABLEBEGINNING#\",\"SPARE1\",\"SPARE2\",\"SPARE3\",\"SPARE4\",\"SPARE5\",\"SPARE6\",\"SPARE7\",\"SPARE8\",\"COLLID\",\"COLLINTCOL#\",\"SPARE9\",\"SPARE10\",\"SPARE11\",\"SPARE12\",\"SPARE13\",\"ACDRRESCOL#\") values ('188452','1','1','22','0','ID','2','22','0','9','0','1',NULL,NULL,'1','0','0','0','0',NULL,NULL,'0','0','0',NULL,NULL,NULL,NULL,NULL,NULL,NULL,'0','0',NULL,NULL,NULL,NULL);";
    private static final String CREATE_A = "insert into \"SYS\".\"COL$\"(\"OBJ#\",\"COL#\",\"SEGCOL#\",\"SEGCOLLENGTH\",\"OFFSET\",\"NAME\",\"TYPE#\",\"LENGTH\",\"FIXEDSTORAGE\",\"PRECISION#\",\"SCALE\",\"NULL$\",\"DEFLENGTH\",\"DEFAULT$\",\"INTCOL#\",\"PROPERTY\",\"CHARSETID\",\"CHARSETFORM\",\"EVALEDITION#\",\"UNUSABLEBEFORE#\",\"UNUSABLEBEGINNING#\",\"SPARE1\",\"SPARE2\",\"SPARE3\",\"SPARE4\",\"SPARE5\",\"SPARE6\",\"SPARE7\",\"SPARE8\",\"COLLID\",\"COLLINTCOL#\",\"SPARE9\",\"SPARE10\",\"SPARE11\",\"SPARE12\",\"SPARE13\",\"ACDRRESCOL#\") values ('188452','2','2','30','0','A','1','30','0',NULL,NULL,'0',NULL,NULL,'2','0','873','1','0',NULL,NULL,'0','0','30',NULL,NULL,NULL,NULL,NULL,'16382',NULL,'0','0',NULL,NULL,NULL,NULL);";
    private static final String ADD_N_HIDDEN = "insert into \"SYS\".\"COL$\"(\"OBJ#\",\"COL#\",\"SEGCOL#\",\"SEGCOLLENGTH\",\"OFFSET\",\"NAME\",\"TYPE#\",\"LENGTH\",\"FIXEDSTORAGE\",\"PRECISION#\",\"SCALE\",\"NULL$\",\"DEFLENGTH\",\"DEFAULT$\",\"INTCOL#\",\"PROPERTY\",\"CHARSETID\",\"CHARSETFORM\",\"EVALEDITION#\",\"UNUSABLEBEFORE#\",\"UNUSABLEBEGINNING#\",\"SPARE1\",\"SPARE2\",\"SPARE3\",\"SPARE4\",\"SPARE5\",\"SPARE6\",\"SPARE7\",\"SPARE8\",\"COLLID\",\"COLLINTCOL#\",\"SPARE9\",\"SPARE10\",\"SPARE11\",\"SPARE12\",\"SPARE13\",\"ACDRRESCOL#\") values ('188452','0','3','126','0','SYS_NC00003$','23','126','0',NULL,NULL,'0',NULL,NULL,'3','549755814176','0','0','0',NULL,NULL,'0','0','0',NULL,NULL,NULL,NULL,NULL,NULL,NULL,'0','0',NULL,NULL,NULL,NULL);";
    private static final String ADD_N = "insert into \"SYS\".\"COL$\"(\"OBJ#\",\"COL#\",\"SEGCOL#\",\"SEGCOLLENGTH\",\"OFFSET\",\"NAME\",\"TYPE#\",\"LENGTH\",\"FIXEDSTORAGE\",\"PRECISION#\",\"SCALE\",\"NULL$\",\"DEFLENGTH\",\"DEFAULT$\",\"INTCOL#\",\"PROPERTY\",\"CHARSETID\",\"CHARSETFORM\",\"EVALEDITION#\",\"UNUSABLEBEFORE#\",\"UNUSABLEBEGINNING#\",\"SPARE1\",\"SPARE2\",\"SPARE3\",\"SPARE4\",\"SPARE5\",\"SPARE6\",\"SPARE7\",\"SPARE8\",\"COLLID\",\"COLLINTCOL#\",\"SPARE9\",\"SPARE10\",\"SPARE11\",\"SPARE12\",\"SPARE13\",\"ACDRRESCOL#\") values ('188452','3','4','30','0','N','1','30','0',NULL,NULL,'0','6','''dflt''','4','1073741824','873','1','0',NULL,NULL,'0','0','30',NULL,NULL,NULL,NULL,NULL,'16382',NULL,'0','0',NULL,NULL,NULL,NULL);";
    private static final String ADD_P = "insert into \"SYS\".\"COL$\"(\"OBJ#\",\"COL#\",\"SEGCOL#\",\"SEGCOLLENGTH\",\"OFFSET\",\"NAME\",\"TYPE#\",\"LENGTH\",\"FIXEDSTORAGE\",\"PRECISION#\",\"SCALE\",\"NULL$\",\"DEFLENGTH\",\"DEFAULT$\",\"INTCOL#\",\"PROPERTY\",\"CHARSETID\",\"CHARSETFORM\",\"EVALEDITION#\",\"UNUSABLEBEFORE#\",\"UNUSABLEBEGINNING#\",\"SPARE1\",\"SPARE2\",\"SPARE3\",\"SPARE4\",\"SPARE5\",\"SPARE6\",\"SPARE7\",\"SPARE8\",\"COLLID\",\"COLLINTCOL#\",\"SPARE9\",\"SPARE10\",\"SPARE11\",\"SPARE12\",\"SPARE13\",\"ACDRRESCOL#\") values ('188452','4','5','30','0','P','1','30','0',NULL,NULL,'0',NULL,NULL,'5','0','873','1','0',NULL,NULL,'0','0','30',NULL,NULL,NULL,NULL,NULL,'16382',NULL,'0','0',NULL,NULL,NULL,NULL);";
    private static final String DROP_N_HIDDEN = "delete from \"SYS\".\"COL$\" where \"OBJ#\" = '188452' and \"COL#\" = '0' and \"SEGCOL#\" = '3' and \"SEGCOLLENGTH\" = '126' and \"OFFSET\" = '0' and \"NAME\" = 'SYS_NC00003$' and \"TYPE#\" = '23' and \"LENGTH\" = '126' and \"FIXEDSTORAGE\" = '0' and \"PRECISION#\" IS NULL and \"SCALE\" IS NULL and \"NULL$\" = '0' and \"DEFLENGTH\" IS NULL and \"DEFAULT$\" IS NULL and \"INTCOL#\" = '3' and \"PROPERTY\" = '549755814176' and \"CHARSETID\" = '0' and \"CHARSETFORM\" = '0' and \"EVALEDITION#\" = '0' and \"UNUSABLEBEFORE#\" IS NULL and \"UNUSABLEBEGINNING#\" IS NULL and \"SPARE1\" = '0' and \"SPARE2\" = '0' and \"SPARE3\" = '0' and \"SPARE4\" IS NULL and \"SPARE5\" IS NULL and \"SPARE6\" IS NULL and \"SPARE7\" IS NULL and \"SPARE8\" IS NULL and \"COLLID\" IS NULL and \"COLLINTCOL#\" IS NULL and \"SPARE9\" = '0' and \"SPARE10\" = '0' and \"SPARE11\" IS NULL and \"SPARE12\" IS NULL and \"SPARE13\" IS NULL and \"ACDRRESCOL#\" IS NULL;";
    private static final String DROP_N = "delete from \"SYS\".\"COL$\" where \"OBJ#\" = '188452' and \"COL#\" = '3' and \"SEGCOL#\" = '4' and \"SEGCOLLENGTH\" = '30' and \"OFFSET\" = '0' and \"NAME\" = 'N' and \"TYPE#\" = '1' and \"LENGTH\" = '30' and \"FIXEDSTORAGE\" = '0' and \"PRECISION#\" IS NULL and \"SCALE\" IS NULL and \"NULL$\" = '0' and \"DEFLENGTH\" = '6' and \"DEFAULT$\" = '''dflt''' and \"INTCOL#\" = '4' and \"PROPERTY\" = '1073741824' and \"CHARSETID\" = '873' and \"CHARSETFORM\" = '1' and \"EVALEDITION#\" = '0' and \"UNUSABLEBEFORE#\" IS NULL and \"UNUSABLEBEGINNING#\" IS NULL and \"SPARE1\" = '0' and \"SPARE2\" = '0' and \"SPARE3\" = '30' and \"SPARE4\" IS NULL and \"SPARE5\" IS NULL and \"SPARE6\" IS NULL and \"SPARE7\" IS NULL and \"SPARE8\" IS NULL and \"COLLID\" = '16382' and \"COLLINTCOL#\" IS NULL and \"SPARE9\" = '0' and \"SPARE10\" = '0' and \"SPARE11\" IS NULL and \"SPARE12\" IS NULL and \"SPARE13\" IS NULL and \"ACDRRESCOL#\" IS NULL;";
    private static final String DROP_N_RENUMBER_COLUMN = "update \"SYS\".\"COL$\" set \"COL#\" = '3' where \"OBJ#\" = '188452' and \"COL#\" = '4' and \"INTCOL#\" = '5';";
    private static final String DROP_N_RENUMBER_SEGMENT = "update \"SYS\".\"COL$\" set \"SEGCOL#\" = '3' where \"OBJ#\" = '188452' and \"SEGCOL#\" = '5' and \"INTCOL#\" = '5';";
    private static final String DROP_N_RENUMBER_INTERNAL = "update \"SYS\".\"COL$\" set \"INTCOL#\" = '3' where \"OBJ#\" = '188452' and \"INTCOL#\" = '5';";

    private ColumnDictionaryChangeParser parser;
    private OracleDdlParser ddlParser;
    private Tables tables;

    @BeforeEach
    void beforeEach() {
        parser = new ColumnDictionaryChangeParser(new OracleConnectorConfig(Configuration.empty()));
        ddlParser = new OracleDdlParser();
        ddlParser.setCurrentDatabase(TABLE_ID.catalog());
        ddlParser.setCurrentSchema(TABLE_ID.schema());
        tables = new Tables(false, OracleRelationalMetadataFactory.INSTANCE);
    }

    @Test
    @FixFor("debezium/dbz#1283")
    void shouldParseColumnDictionaryChanges() {
        assertThat(parser.parse(CREATE_ID)).isEqualTo(new ColumnDictionaryChange(OBJECT_ID, ColumnDictionaryChange.NONE, 1, "ID"));
        assertThat(parser.parse(ADD_N_HIDDEN)).isEqualTo(new ColumnDictionaryChange(OBJECT_ID, ColumnDictionaryChange.NONE, 3, "SYS_NC00003$"));
        assertThat(parser.parse(ADD_N)).isEqualTo(new ColumnDictionaryChange(OBJECT_ID, ColumnDictionaryChange.NONE, 4, "N"));
        assertThat(parser.parse(DROP_N)).isEqualTo(new ColumnDictionaryChange(OBJECT_ID, 4, ColumnDictionaryChange.NONE, "N"));

        final ColumnDictionaryChange renumbered = parser.parse(DROP_N_RENUMBER_SEGMENT);
        assertThat(renumbered).isEqualTo(new ColumnDictionaryChange(OBJECT_ID, 5, 3, null));
        assertThat(renumbered.changesSegmentColumnIds()).isTrue();

        // The other renumbering updates do not name a row data position
        assertThat(parser.parse(DROP_N_RENUMBER_COLUMN).changesSegmentColumnIds()).isFalse();
        assertThat(parser.parse(DROP_N_RENUMBER_INTERNAL).changesSegmentColumnIds()).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#1283")
    void shouldGiveACreatedTableItsPositions() {
        final ColumnDictionaryChanges changes = changes(CREATE_ID, CREATE_A);

        assertThat(changes.applyTo(OBJECT_ID, null)).containsExactlyInAnyOrderEntriesOf(Map.of("ID", 1, "A", 2));
        assertThat(changes.getObjectIdsChangedWithoutSchemaChange()).isEmpty();
    }

    @Test
    @FixFor({ "debezium/dbz#1283", "debezium/dbz#1348" })
    void shouldKeepPositionsThroughAddingAndDroppingColumns() {
        Table table = table("CREATE TABLE T2843_GRANT (ID NUMBER(9) PRIMARY KEY, A VARCHAR2(30))", Map.of("ID", 1, "A", 2));

        // Adding a column with a default adds the hidden column with the default first
        table = alter(table, "ALTER TABLE T2843_GRANT ADD (N VARCHAR2(30) DEFAULT 'dflt')", changes(ADD_N_HIDDEN, ADD_N));
        assertThat(segmentColumnIds(table)).containsExactly(1, 2, 4);
        assertThat(((OracleTable) table).hiddenSegmentColumnIds()).containsExactly(3);

        table = alter(table, "ALTER TABLE T2843_GRANT ADD (P VARCHAR2(30))", changes(ADD_P));
        assertThat(segmentColumnIds(table)).containsExactly(1, 2, 4, 5);

        // Dropping the column removes it and its hidden column and renumbers the column after them
        table = alter(table, "ALTER TABLE T2843_GRANT DROP COLUMN N",
                changes(DROP_N_HIDDEN, DROP_N, DROP_N_RENUMBER_COLUMN, DROP_N_RENUMBER_SEGMENT, DROP_N_RENUMBER_INTERNAL));
        assertThat(segmentColumnIds(table)).containsExactly(1, 2, 3);
        assertThat(((OracleTable) table).hiddenSegmentColumnIds()).isEmpty();
    }

    @Test
    @FixFor("debezium/dbz#1283")
    void shouldNotApplyChangesToATableWithoutPositions() {
        ddlParser.parse("CREATE TABLE T2843_GRANT (ID NUMBER(9) PRIMARY KEY, A VARCHAR2(30))", tables);
        final ColumnDictionaryChanges changes = changes(ADD_N_HIDDEN, ADD_N);

        assertThat(changes.applyTo(OBJECT_ID, tables.forTable(TABLE_ID))).isNull();
    }

    @Test
    @FixFor("debezium/dbz#1283")
    void shouldNotApplyChangesThatAreIncomplete() {
        final Table table = table("CREATE TABLE T2843_GRANT (ID NUMBER(9) PRIMARY KEY, A VARCHAR2(30))", Map.of("ID", 1, "A", 2));

        // A change of the transaction could not be parsed, and it may have been for this table
        final ColumnDictionaryChanges changes = changes(ADD_P);
        changes.markIncomplete();

        assertThat(changes.applyTo(OBJECT_ID, table)).isNull();
        // The positions are cleared even when the schema change was applied before
        changes.markApplied(OBJECT_ID);
        assertThat(changes.getObjectIdsChangedWithoutSchemaChange()).containsExactly(OBJECT_ID);

        changes.clear();
        changes.add(parser.parse(ADD_P));
        assertThat(changes.applyTo(OBJECT_ID, table)).isNotNull();
    }

    @Test
    @FixFor("debezium/dbz#1283")
    void shouldReportPositionsChangedWithoutSchemaChange() {
        final ColumnDictionaryChanges changes = changes(DROP_N_HIDDEN, DROP_N, DROP_N_RENUMBER_SEGMENT);
        assertThat(changes.getObjectIdsChangedWithoutSchemaChange()).containsExactly(OBJECT_ID);

        changes.applyTo(OBJECT_ID, null);
        assertThat(changes.getObjectIdsChangedWithoutSchemaChange()).isEmpty();

        // The DDL turned out not to change the table
        changes.markNotApplied(OBJECT_ID);
        assertThat(changes.getObjectIdsChangedWithoutSchemaChange()).containsExactly(OBJECT_ID);

        // A schema change skipped because it was already sent before a restart was applied with its changes then
        changes.markApplied(OBJECT_ID);
        assertThat(changes.getObjectIdsChangedWithoutSchemaChange()).isEmpty();

        // Changes that move no position, like those of a renamed column, need no clearing
        assertThat(changes(DROP_N_RENUMBER_COLUMN, DROP_N_RENUMBER_INTERNAL).getObjectIdsChangedWithoutSchemaChange()).isEmpty();
    }

    private ColumnDictionaryChanges changes(String... redoSql) {
        final ColumnDictionaryChanges changes = new ColumnDictionaryChanges();
        for (String sql : redoSql) {
            changes.add(parser.parse(sql));
        }
        return changes;
    }

    private Table table(String ddl, Map<String, Integer> segmentColumnIds) {
        ddlParser.parse(ddl, tables);
        final Table table = SegmentColumnIds.apply(tables.forTable(TABLE_ID), segmentColumnIds);
        tables.overwriteTable(table);
        return table;
    }

    private Table alter(Table before, String ddl, ColumnDictionaryChanges changes) {
        final Map<String, Integer> segmentColumnIds = changes.applyTo(OBJECT_ID, before);
        ddlParser.parse(ddl, tables);
        final Table table = SegmentColumnIds.apply(tables.forTable(TABLE_ID), segmentColumnIds);
        tables.overwriteTable(table);
        return table;
    }

    private static int[] segmentColumnIds(Table table) {
        return table.columns().stream()
                .mapToInt(column -> ((OracleColumn) column).segmentColumnId())
                .toArray();
    }
}
